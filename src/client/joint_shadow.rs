//! Estimated message-boundary observer. All state belongs to one config generation.
use super::{Attempt, ClientConfig, Key, Runtime, NEXT};
use crate::models::requests::MessageContent;
use axum::http::HeaderMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    time::Instant,
};

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    // Features are running, waiting and recent request TPOT (seconds).
    weights: [f64; 3],
    scales: [f64; 3],
    max_waiting: u32,
    risk: Vec<[f64; 2]>,
    // Cumulative eviction probability by estimated intervening tokens.
    eviction: Vec<[f64; 2]>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    model: String,
    profiles: HashMap<String, Profile>,
    ceiling: f64,
    slack: f64,
    min_gain: u32,
    pending_probability: f64,
    return_probability: f64,
    bytes_per_token: f64,
    ttl_secs: u32,
}

use super::{interpolate, probability, valid_curve};
impl Profile {
    fn risk_at(&self, n: f64, q: f64, p: Option<f64>) -> Option<f64> {
        if q > self.max_waiting as f64 {
            return None;
        }
        let t = if self.weights[2] > 0. {
            p.filter(|v| *v > 0.)?
        } else {
            0.
        };
        let mut l = 0.;
        for (k, v) in [n, q, t].into_iter().enumerate() {
            if !v.is_finite() || v < 0. {
                return None;
            }
            l += self.weights[k] * (v / self.scales[k]).ln_1p();
        }
        interpolate(&self.risk, 100. * l)
    }
}

impl Policy {
    pub(super) fn matches(&self, clients: &[ClientConfig], model: &str) -> bool {
        self.model == model
            && clients.len() == self.profiles.len()
            && self
                .profiles
                .keys()
                .all(|n| clients.iter().any(|c| c.name == *n))
    }
    pub(super) fn valid(&self) -> bool {
        !self.model.trim().is_empty()
            && self.profiles.keys().all(|n| !n.trim().is_empty())
            && (2..=64).contains(&self.profiles.len())
            && [
                self.ceiling,
                self.slack,
                self.pending_probability,
                self.return_probability,
            ]
            .into_iter()
            .all(probability)
            && (1.0..=16.0).contains(&self.bytes_per_token)
            && self.ttl_secs > 0
            && self.profiles.values().all(|p| {
                valid_curve(&p.risk)
                    && valid_curve(&p.eviction)
                    && p.eviction[0] == [0., 0.]
                    && p.eviction.last().is_some_and(|v| v[1] == 1.)
                    && p.weights.iter().all(|x| x.is_finite() && *x >= 0.)
                    && p.weights.iter().any(|x| *x > 0.)
                    && p.scales.iter().all(|x| x.is_finite() && *x > 0.)
            })
    }
}

#[derive(Debug)]
struct Candidate<'a> {
    name: &'a str,
    risk: f64,
    hit: f64,
    extra: f64,
    loss: f64,
}
impl Candidate<'_> {
    fn value(&self) -> f64 {
        self.hit + self.extra - self.loss
    }
}

fn choose<'a>(
    rows: &'a [Candidate<'a>],
    ceiling: f64,
    slack: f64,
    margin: u32,
) -> Option<(&'a str, &'static str)> {
    let order =
        |a: &Candidate, b: &Candidate| a.risk.total_cmp(&b.risk).then_with(|| a.name.cmp(b.name));
    let anchor = rows.iter().min_by(|a, b| order(a, b))?;
    if anchor.risk > ceiling {
        return Some((anchor.name, "degraded"));
    }
    let limit = ceiling.min(anchor.risk + slack);
    let best = rows
        .iter()
        .filter(|r| r.risk <= limit)
        .min_by(|a, b| b.value().total_cmp(&a.value()).then_with(|| order(a, b)))?;
    if best.value() - anchor.value() > margin as f64 {
        Some((best.name, "cache_override"))
    } else {
        Some((anchor.name, "load_anchor"))
    }
}

#[derive(Clone)]
struct Prefix {
    session: Key,
    ends: Vec<(Key, u32)>,
    tokens: u32,
}

// Message boundaries are deliberately conservative. Only retain cumulative digests.
fn prefix(body: &Value, headers: &HeaderMap, scale: f64) -> Option<Prefix> {
    let messages = body.get("messages")?.as_array()?;
    if messages.is_empty() || messages.len() > 256 {
        return None;
    }
    let mut digest = Sha256::new();
    for key in ["authorization", "x-api-key", "x-tenant-id"] {
        let bytes = headers.get(key).map(|v| v.as_bytes()).unwrap_or_default();
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    digest.update(super::template_key(body)?);
    for k in ["cache_salt", "prompt_cache_key"] {
        let encoded = serde_json::to_vec(&body[k]).ok()?;
        digest.update((encoded.len() as u64).to_be_bytes());
        digest.update(encoded);
    }
    let mut bytes = 0;
    let mut session = None;
    let mut ends = Vec::new();
    for msg in messages {
        // Estimate text only. Hash the complete message including all non-text parts.
        let content = &msg["content"];
        let n = if content.is_null() && msg["tool_calls"].is_array() {
            0
        } else {
            match MessageContent::deserialize(content).ok()? {
                MessageContent::String(s) => s.len(),
                MessageContent::Array(parts) => parts
                    .iter()
                    .filter_map(|p| p.text.as_ref())
                    .map(String::len)
                    .sum(),
            }
        };
        bytes += n;
        if bytes > 1_048_576 {
            return None;
        }
        digest.update(serde_json::to_vec(msg).ok()?);
        let key: Key = digest.clone().finalize().into();
        if msg["role"] == "user" && session.is_none() {
            session = Some(key)
        }
        ends.push((key, (bytes as f64 / scale) as u32));
    }
    let tokens = ends.last()?.1;
    Some(Prefix {
        session: session.unwrap_or(ends.last()?.0),
        ends,
        tokens,
    })
}

fn overlap(a: &Prefix, b: &Prefix) -> f64 {
    a.ends
        .iter()
        .zip(&b.ends)
        .take_while(|(x, y)| x.0 == y.0)
        .last()
        .map_or(0., |(x, _)| x.1 as f64)
}

struct Entry {
    prefix: Prefix,
    at: Instant,
    watermark: f64,
}
#[derive(Default)]
pub(super) struct State {
    written: f64,
    recent: VecDeque<Entry>,
    pending: HashMap<u64, Prefix>,
}
impl State {
    fn estimate(&self, policy: &Policy, profile: &Profile, req: &Prefix) -> (f64, f64, f64) {
        let eviction = |x| interpolate(&profile.eviction, x).unwrap_or(1.);
        let live = || {
            self.recent
                .iter()
                .filter(|e| e.at.elapsed().as_secs() < policy.ttl_secs as u64)
        };
        let hit = live()
            .map(|e| overlap(req, &e.prefix) * (1. - eviction(self.written - e.watermark)))
            .fold(0., f64::max);
        let possible = self
            .pending
            .values()
            .map(|p| overlap(req, p))
            .fold(0., f64::max);
        let extra = (possible - hit).max(0.) * policy.pending_probability;
        let added = (req.tokens as f64 - hit - extra).max(0.);
        let loss = live()
            .filter(|e| e.prefix.session != req.session)
            .map(|e| {
                let z = self.written - e.watermark;
                let unique = e.prefix.tokens as f64 - overlap(req, &e.prefix);
                policy.return_probability * unique * (eviction(z + added) - eviction(z)).max(0.)
            })
            .sum();
        (hit, extra, loss)
    }
    fn record(&mut self, prefix: Prefix, added: f64) {
        self.written += added;
        self.recent.retain(|e| e.prefix.session != prefix.session);
        if self.recent.len() >= 256 {
            self.recent.pop_front();
        }
        self.recent.push_back(Entry {
            prefix,
            at: Instant::now(),
            watermark: self.written,
        });
    }
}

pub(super) fn begin(
    rt: &Arc<Runtime>,
    policy: &Policy,
    actual: &str,
    body: &Value,
    headers: &HeaderMap,
) -> Option<Attempt> {
    let Some(req) = prefix(body, headers, policy.bytes_per_token) else {
        rt.skipped("unsupported_prompt");
        return None;
    };
    let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let Ok(mut states) = rt.states.try_lock() else {
        rt.skipped("estimated_busy");
        return None;
    };
    let mut rows = Vec::new();
    for (name, profile) in &policy.profiles {
        let risk = rt
            .metrics
            .get(name)
            .and_then(|(n, q, tpot)| profile.risk_at(n, q, tpot));
        let Some(risk) = risk else {
            rows.clear();
            break;
        };
        let (hit, extra, loss) = states
            .entry(name.clone())
            .or_default()
            .estimate(policy, profile, &req);
        rows.push(Candidate {
            name,
            risk,
            hit,
            extra,
            loss,
        });
    }
    let state = states.entry(actual.to_owned()).or_default();
    if state.pending.len() >= 128 {
        rt.skipped("pending_limit");
        return None;
    }
    state.pending.insert(id, req);
    drop(states);
    if let Some((suggested, reason)) = choose(&rows, policy.ceiling, policy.slack, policy.min_gain)
    {
        tracing::info!(id, actual, suggested, reason, disagrees = actual != suggested, candidates = ?rows, "joint_shadow");
    } else {
        tracing::info!(id, actual, reason = "snapshot_unavailable", "joint_shadow");
    }
    Some(Attempt {
        settled: false,
        runtime: rt.clone(),
        actual: actual.to_owned(),
        research_tokens: None,
        id,
    })
}

pub(super) fn finish(a: &Attempt, result: Option<(Option<u64>, Option<u64>)>) {
    let mut states = a.runtime.states.lock().unwrap_or_else(|e| e.into_inner());
    let Some(state) = states.get_mut(&a.actual) else {
        return;
    };
    let Some(prefix) = state.pending.remove(&a.id) else {
        return;
    };
    if let Some((prompt, cached)) = result {
        let added = match (prompt, cached) {
            (Some(t), Some(h)) if h <= t => (t - h) as f64,
            _ => prefix.tokens as f64,
        };
        state.record(prefix, added);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn budget_and_loss() {
        let mut rows = [
            Candidate {
                name: "A",
                risk: 0.082,
                hit: 24576.,
                extra: 2048.,
                loss: 1024.,
            },
            Candidate {
                name: "B",
                risk: 0.034,
                hit: 12288.,
                extra: 2048.,
                loss: 2048.,
            },
            Candidate {
                name: "C",
                risk: 0.025,
                hit: 8192.,
                extra: 0.,
                loss: 1024.,
            },
        ];
        assert_eq!(choose(&rows, 0.05, 0.01, 1024).unwrap().0, "B");
        assert_eq!(choose(&rows, 0.05, 0.008, 1024).unwrap().0, "C");
        assert_eq!(choose(&rows, 0.02, 0.1, 0), Some(("C", "degraded")));
        rows[1].loss = 8192.;
        assert_eq!(choose(&rows, 0.05, 0.01, 1024).unwrap().0, "C");
        assert!(choose(&[], 0.1, 0.1, 0).is_none());
    }
    #[test]
    fn scope_and_overlap() {
        let msg = serde_json::json!({"messages":[{"role":"user","content":"first message"}]});
        let mut headers = HeaderMap::new();
        let a = prefix(&msg, &headers, 1.).unwrap();
        assert_eq!(overlap(&a, &a), 13.);
        headers.insert("x-tenant-id", "other".parse().unwrap());
        assert_eq!(overlap(&a, &prefix(&msg, &headers, 1.).unwrap()), 0.);
    }
    #[test]
    fn calibration_domain() {
        let mut p = Profile {
            weights: [1., 0., 0.],
            scales: [1.; 3],
            max_waiting: 0,
            risk: vec![[0., 0.], [100., 1.]],
            eviction: vec![],
        };
        assert_eq!(p.risk_at(0., 1., None), None);
        assert_eq!(p.risk_at(9., 0., None), None);
        assert!((p.risk_at(1., 0., None).unwrap() - 2f64.ln()).abs() < 1e-9);
        p.weights[2] = 1.;
        assert_eq!(p.risk_at(0., 0., None), None);
        assert!(!valid_curve(&[[0., 0.5], [1., 0.1]]));
    }

    #[test]
    fn pending_is_incremental_and_pressure_only_counts_new_loss() {
        let mut p: Policy = serde_yaml::from_str(
            r#"
model: demo
ceiling: 0.05
slack: 0.01
min_gain: 0
pending_probability: 0.5
return_probability: 0.5
bytes_per_token: 1
ttl_secs: 60
profiles:
  a: &backend
    weights: [1,1,0]
    scales: [16,8,1]
    max_waiting: 8
    risk: [[0,0],[300,1]]
    eviction: [[0,0],[100,1]]
  b: *backend
"#,
        )
        .unwrap();
        assert!(p.valid());
        let profile = &p.profiles["a"];
        let req = Prefix {
            session: [1; 32],
            ends: vec![([1; 32], 20)],
            tokens: 20,
        };
        let old = Prefix {
            session: [2; 32],
            ends: vec![([2; 32], 40)],
            tokens: 40,
        };
        let mut state = State::default();
        state.record(old, 40.);
        state.pending.insert(1, req.clone());
        state.pending.insert(2, req.clone());
        assert_eq!(state.estimate(&p, profile, &req), (0., 10., 2.));
        state.record(req.clone(), 20.);
        assert_eq!(state.estimate(&p, profile, &req), (20., 0., 0.));
        p.slack = f64::NAN;
        assert!(!p.valid());
    }

    #[test]
    fn parts_tools_and_templates() {
        let mut body = serde_json::json!({"messages":[
          {"role":"user","content":[{"type":"text","text":"hello"},{"type":"image_url","image_url":{"url":"one"}}]},
          {"role":"assistant","content":null,"tool_calls":[{"id":"x"}]}],
          "chat_template_kwargs":{"enable_thinking":false}});
        let parse = |b: &Value| prefix(b, &HeaderMap::new(), 1.).unwrap();
        let p = parse(&body);
        assert_eq!(p.tokens, 5);
        assert_eq!(p.ends.len(), 2);
        body["chat_template_kwargs"]["enable_thinking"] = true.into();
        let q = parse(&body);
        assert_eq!(overlap(&p, &q), 0.);
        body["messages"][0]["content"][1]["image_url"]["url"] = "two".into();
        assert_ne!(q.session, parse(&body).session);
    }

    #[tokio::test]
    async fn contention_and_cancel_are_accounted_for() {
        let cfg: super::super::Settings = serde_yaml::from_str(
            r#"
mode: shadow
estimated:
  model: demo
  ceiling: 0.05
  slack: 0.01
  min_gain: 0
  pending_probability: 0.5
  return_probability: 0.2
  bytes_per_token: 3.2
  ttl_secs: 60
  profiles:
    a: &backend
      weights: [1, 1, 0]
      scales: [16, 8, 1]
      max_waiting: 8
      risk: [[0, 0], [300, 1]]
      eviction: [[0, 0], [8192, 1]]
    b: *backend
"#,
        )
        .unwrap();
        let rt = &cfg.0;
        let body = serde_json::json!({"messages":[{"role":"user","content":"test"}]});
        let headers = HeaderMap::new();
        {
            let _busy = rt.states.lock().unwrap();
            assert!(rt.begin("a", &body, &headers).is_none());
            assert_eq!(rt.dropped.load(std::sync::atomic::Ordering::Relaxed), 1);
        }
        let pool = ["a", "b"].map(|name| ClientConfig {
            name: name.into(),
            ..Default::default()
        });
        use crate::client::feedback;
        let output = feedback::scope(
            cfg.observer(&pool, "demo"),
            feedback::attempt(async {
                feedback::begin("a", &body, &headers);
                assert_eq!(rt.states.lock().unwrap()["a"].pending.len(), 1);
                503
            }),
        )
        .await;
        assert_eq!(output, 503);
        let state = rt.states.lock().unwrap().remove("a").unwrap();
        assert!(state.pending.is_empty() && state.recent.is_empty());
    }

    #[test]
    fn template_options_and_tool_only_history() {
        let mut msg = serde_json::json!({"messages":[{"role":"assistant","content":null,"tool_calls":[{"id":"a"}]},{"role":"tool","content":"result"}]});
        let parse = |m: &Value| prefix(m, &HeaderMap::new(), 1.).unwrap();
        let a = parse(&msg);
        assert_eq!(a.tokens, 6);
        msg["add_generation_prompt"] = true.into();
        assert_eq!(overlap(&a, &parse(&msg)), 0.);
    }
}
