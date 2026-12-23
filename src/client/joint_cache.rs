//! Joint cache strategy. Shadow is the only accepted mode. Ranking stays
//! with the baseline, while observations run only on actual dispatches.
#[path = "joint_shadow.rs"]
mod estimated;
#[path = "joint_metrics.rs"]
mod metrics;
#[path = "research.rs"]
mod research;
use super::{cache_weave, feedback};
use crate::config::types::ClientConfig;
use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
type Key = [u8; 32];
// Bind both observers to the same final upstream template. Length framing
// keeps adjacent JSON scalars from producing ambiguous digest inputs.
fn template_key(body: &Value) -> Option<Key> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    for name in [
        "model",
        "tools",
        "chat_template",
        "chat_template_kwargs",
        "documents",
        "add_generation_prompt",
        "continue_final_message",
        "tool_choice",
        "parallel_tool_calls",
        "reasoning_effort",
    ] {
        let bytes = serde_json::to_vec(&body[name]).ok()?;
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    Some(hash.finalize().into())
}
static NEXT: AtomicU64 = AtomicU64::new(1);

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Shadow,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    mode: Mode,
    #[serde(skip_serializing_if = "Option::is_none")]
    estimated: Option<estimated::Policy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    research: Option<research::Config>,
}
struct Runtime {
    spec: Spec,
    metrics: metrics::Probes,
    states: Mutex<HashMap<String, estimated::State>>,
    history: Mutex<research::History>,
    input: Option<research::Input>,
    dropped: AtomicU64,
}
impl Runtime {
    fn skipped(&self, reason: &'static str) {
        let total = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::warn!(total, reason, "joint_cache_dropped");
    }
    fn begin(self: &Arc<Self>, actual: &str, body: &Value, headers: &HeaderMap) -> Option<Attempt> {
        // A forecast or a load-only profile can still operate with prefix caching off.
        if (self.spec.estimated.is_some() || self.input.is_some()) && self.metrics.cache_disabled()
        {
            self.skipped("prefix_cache_disabled");
            return None;
        }
        if let Some(cfg) = &self.spec.research {
            return research::begin(self, cfg, actual, body, headers);
        }
        estimated::begin(self, self.spec.estimated.as_ref()?, actual, body, headers)
    }
}
#[derive(Clone)]
pub struct Settings(Arc<Runtime>);
impl std::fmt::Debug for Settings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JointCache(Shadow)")
    }
}
impl Serialize for Settings {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.spec.serialize(s)
    }
}
impl<'de> Deserialize<'de> for Settings {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let spec = Spec::deserialize(d)?;
        let input = match (&spec.estimated, &spec.research) {
            (Some(p), None) if p.valid() => None,
            (None, Some(r)) => r.validate().map_err(D::Error::custom)?,
            _ => {
                return Err(D::Error::custom(
                    "joint_cache needs one valid estimated or research profile",
                ))
            }
        };
        Ok(Self(Arc::new(Runtime {
            spec,
            input,
            metrics: Default::default(),
            states: Default::default(),
            history: Default::default(),
            dropped: AtomicU64::new(0),
        })))
    }
}
impl Settings {
    pub(crate) fn observer(
        &self,
        clients: &[ClientConfig],
        model: &str,
    ) -> Option<feedback::Observer> {
        let rt = &self.0;
        let matches = if let Some(r) = &rt.spec.research {
            r.matches(clients, model)
        } else {
            rt.spec.estimated.as_ref()?.matches(clients, model)
        };
        if !matches {
            return None;
        }
        for c in clients {
            let forecast = rt
                .spec
                .research
                .as_ref()
                .is_some_and(|r| r.predict(&c.name));
            rt.metrics.start(c, forecast);
        }
        let rt = rt.clone();
        Some(Arc::new(move |name, body, headers| {
            rt.begin(name, body, headers)
                .map(|a| Box::new(a) as Box<dyn feedback::Completion>)
        }))
    }
}
pub(crate) fn order(
    clients: &[ClientConfig],
    active: Option<&HashMap<String, i64>>,
    model: &str,
    keys: Option<&[(String, usize, usize)]>,
) -> Vec<usize> {
    cache_weave::order(clients, active, model, keys)
}
struct Attempt {
    runtime: Arc<Runtime>,
    actual: String,
    settled: bool,
    research_tokens: Option<usize>,
    id: u64,
}
impl feedback::Completion for Attempt {
    fn first_content(&self) {
        if self.research_tokens.is_some() {
            research::visible(&self.runtime, self.id)
        }
    }
    fn complete(mut self: Box<Self>, usage: Option<&Value>) {
        let cached = usage.and_then(feedback::cached_tokens_from_usage);
        let prompt = usage.and_then(|u| u["prompt_tokens"].as_u64());
        if let Some(expected) = self.research_tokens {
            let verified = prompt == Some(expected as u64);
            research::finish(&self.runtime, self.id, verified);
            tracing::info!(id = self.id, verified, ?cached, ?prompt, "shadow_completed");
        } else {
            estimated::finish(&self, Some((prompt, cached)));
            tracing::info!(id = self.id, ?cached, ?prompt, "joint_shadow_completed");
        }
        self.settled = true;
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        if self.research_tokens.is_some() {
            research::finish(&self.runtime, self.id, false)
        } else {
            estimated::finish(self, None)
        }
    }
}

fn probability(x: f64) -> bool {
    (0.0..=1.0).contains(&x)
}

fn valid_curve(v: &[[f64; 2]]) -> bool {
    v.len() >= 2
        && v.len() <= 256
        && v.iter()
            .all(|[x, y]| x.is_finite() && *x >= 0. && probability(*y))
        && v.windows(2)
            .all(|w| w[0][0] < w[1][0] && w[0][1] <= w[1][1])
}

fn interpolate(v: &[[f64; 2]], x: f64) -> Option<f64> {
    let w = v.windows(2).find(|w| w[0][0] <= x && x <= w[1][0])?;
    let [[a, b], [c, d]] = [w[0], w[1]];
    Some(b + (d - b) * (x - a) / (c - a))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::types::{LoadBalancingConfig, LoadBalancingStrategy};
    const PROFILE: &str = r#"
strategy: joint_cache
joint_cache:
  mode: shadow
  research:
    model: demo
    backends:
      - {name: small, preset: N_Q_TPOT, forecast_9b: true}
      - {name: large, preset: N_plus_Q}
"#;
    #[test]
    fn config_gate_and_reload() {
        let parse = |s: &str| serde_yaml::from_str::<LoadBalancingConfig>(s);
        assert!(matches!(
            parse("{}").unwrap().strategy,
            LoadBalancingStrategy::Deterministic
        ));
        assert!(parse("strategy: cache_weave")
            .unwrap()
            .joint_cache
            .is_none());
        assert!(parse("strategy: joint_cache").is_err());
        for bad in [
            PROFILE.replace("shadow", "active"),
            PROFILE.replace("N_plus_Q", "unknown"),
            PROFILE.replace("large", "small"),
        ] {
            assert!(parse(&bad).is_err());
        }
        let cfg = parse(PROFILE).unwrap();
        assert!(cfg.strategy.needs_active_counts());
        let new = parse(&serde_yaml::to_string(&cfg).unwrap()).unwrap();
        let old = cfg.joint_cache.unwrap();
        assert!(!Arc::ptr_eq(&old.0, &new.joint_cache.unwrap().0));
        let r = old.0.spec.research.as_ref().unwrap();
        assert!(r.predict("small") && !r.predict("large"));
        assert!(old.observer(&[], "demo").is_none());
    }
}
