//! Opt-in observer. No access to the mutable route, breaker or baseline index.
//!
//! Enable only alongside `load_balancing.strategy: cache_weave`. Set
//! `QUEQIAO_JOINT_SHADOW` to inline YAML before starting the gateway. An unset
//! variable disables the observer. Bad profiles disable it with a warning.
//! The model and backend names must match the complete pool. Example for
//! smoke testing only (replace every calibration with deployment data):
//!
//! ```yaml
//! model: demo
//! ceiling: 0.05
//! slack: 0.01
//! min_gain: 1024
//! pending_probability: 0.5
//! return_probability: 0.2
//! bytes_per_token: 3.2
//! ttl_secs: 60
//! profiles:
//!   a: &backend
//!     weights: [1, 1, 0]
//!     scales: [16, 8, 1]
//!     max_waiting: 8
//!     risk: [[0, 0], [300, 1]]
//!     eviction: [[0, 0], [8192, 1]]
//!   b: *backend
//! ```
//!
//! Features are engine running, waiting and per-request TPOT (seconds).
//! Map 100 * sum(weight * log1p(feature / scale)) to reference risk using
//! monotone knots. Outside calibration support report snapshot_unavailable.
//! Among candidates within both ceiling and minimum risk + slack, prefer
//! net prefix tokens only when the gain exceeds min_gain. Eviction knots
//! map estimated intervening token writes to cumulative eviction probability.
//!
//! Text chat only. This first observer uses message boundaries, estimated
//! lengths, a fixed return prior and the first user turn as session proxy.
//! Use matching templates and tokenizers. It cannot see internal DP placement.
//! Compare joint_shadow and joint_shadow_completed events by id. Suggestions
//! do not acquire breaker leases. Only real attempts contribute history.
//! Do not infer counterfactual latency or realized savings from shadow logs.
#[path = "research.rs"]
pub(crate) mod research;
use super::cache_weave;
use crate::config::types::ClientConfig;
use axum::http::HeaderMap;
use once_cell::sync::Lazy;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::{HashMap, VecDeque},
    future::Future,
    sync::Mutex,
    time::Instant,
};

#[derive(Deserialize)]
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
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
    fn valid(&self) -> bool {
        !self.model.is_empty()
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

static POLICY: Lazy<Option<Policy>> = Lazy::new(|| {
    let raw = std::env::var("QUEQIAO_JOINT_SHADOW").ok()?;
    let policy = serde_yaml::from_str::<Policy>(&raw)
        .ok()
        .filter(Policy::valid);
    if policy.is_none() {
        tracing::warn!("invalid joint shadow configuration; observer disabled");
    }
    policy
});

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

type Key = [u8; 32];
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
    for k in [
        "model",
        "tools",
        "chat_template",
        "cache_salt",
        "prompt_cache_key",
    ] {
        digest.update(serde_json::to_vec(&body[k]).ok()?);
    }
    let mut bytes = 0;
    let mut session = None;
    let mut ends = Vec::new();
    for msg in messages {
        let text = msg.get("content")?.as_str()?;
        bytes += text.len();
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
    if tokens == 0 {
        return None;
    }
    Some(Prefix {
        session: session?,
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
struct State {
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

static STATES: Lazy<Mutex<HashMap<String, State>>> = Lazy::new(Default::default);
static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

tokio::task_local! {
    static RESEARCH: bool;
    static ATTEMPT: Cell<Option<Attempt>>;
}

pub(crate) async fn observe<F: Future>(clients: &[ClientConfig], model: &str, f: F) -> F::Output {
    if research::enabled(clients, model) {
        return RESEARCH
            .scope(true, ATTEMPT.scope(Cell::new(None), f))
            .await;
    }
    if let Some(p) = POLICY.as_ref() {
        if p.model == model
            && clients.len() == p.profiles.len()
            && clients.iter().all(|c| p.profiles.contains_key(&c.name))
        {
            return ATTEMPT.scope(Cell::new(None), f).await;
        }
    }
    f.await
}

pub(crate) fn begin(actual: &str, body: &Value, headers: &HeaderMap) {
    let _ = ATTEMPT.try_with(|slot| {
        if RESEARCH.try_with(|flag| *flag).unwrap_or(false) {
            slot.set(research::begin(actual, body, headers));
        } else if let Some(policy) = POLICY.as_ref() {
            if let Some(req) = prefix(body, headers, policy.bytes_per_token) {
                slot.set(evaluate(policy, actual, req));
            }
        }
    });
}

fn evaluate(policy: &Policy, actual: &str, req: Prefix) -> Option<Attempt> {
    let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut states = STATES.try_lock().ok()?;
    let mut rows = Vec::new();
    for (name, profile) in &policy.profiles {
        let risk =
            cache_weave::shadow_metrics(name).and_then(|(n, q, tpot)| profile.risk_at(n, q, tpot));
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
        actual: actual.to_owned(),
        research_tokens: None,
        id,
    })
}

pub(crate) fn take() -> Option<Attempt> {
    ATTEMPT.try_with(Cell::take).ok().flatten()
}

pub(crate) struct Attempt {
    actual: String,
    research_tokens: Option<usize>,
    id: u64,
}
impl Attempt {
    pub(crate) fn first_content(&self) {
        if self.research_tokens.is_some() {
            research::visible(self.id)
        }
    }
    pub(crate) fn complete(self, usage: Option<&Value>) {
        let cached = usage.and_then(cache_weave::cached_tokens_from_usage);
        let prompt = usage.and_then(|u| u["prompt_tokens"].as_u64());
        if let Some(expected) = self.research_tokens {
            let verified = prompt == Some(expected as u64);
            research::finish(self.id, verified);
            tracing::info!(id = self.id, verified, ?cached, ?prompt, "shadow_completed");
            return;
        }
        if let Ok(mut states) = STATES.lock() {
            if let Some(state) = states.get_mut(&self.actual) {
                if let Some(prefix) = state.pending.remove(&self.id) {
                    let added = match (prompt, cached) {
                        (Some(t), Some(h)) if h <= t => (t - h) as f64,
                        _ => prefix.tokens as f64,
                    };
                    state.record(prefix, added);
                }
            }
        }
        tracing::info!(id=self.id,cached=?cached,prompt=?prompt,"joint_shadow_completed");
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        if self.research_tokens.is_some() {
            research::finish(self.id, false);
            return;
        }
        if let Ok(mut states) = STATES.lock() {
            if let Some(state) = states.get_mut(&self.actual) {
                state.pending.remove(&self.id);
            }
        }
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

    #[tokio::test]
    async fn failed_attempt_does_not_create_history() {
        let name = "shadow-cancel-test";
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let req = Prefix {
            session: [3; 32],
            ends: vec![([3; 32], 20)],
            tokens: 20,
        };
        STATES
            .lock()
            .unwrap()
            .entry(name.into())
            .or_default()
            .pending
            .insert(id, req);
        let response = ATTEMPT
            .scope(
                Cell::new(Some(Attempt {
                    actual: name.into(),
                    research_tokens: None,
                    id,
                })),
                async { 503 },
            )
            .await;
        assert_eq!(response, 503);
        let state = STATES.lock().unwrap().remove(name).unwrap();
        assert!(state.pending.is_empty() && state.recent.is_empty());
    }
}
