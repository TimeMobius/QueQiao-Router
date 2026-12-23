//! Frozen research observers for a named pair, ordered [small, large].
//! See research.md for provenance, input contract and abstention rules.
use super::{interpolate, probability, valid_curve, ClientConfig, HeaderMap, Key, Runtime, NEXT};

use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
};

#[derive(Deserialize)]
struct Model {
    zero_queue: bool,
    // Feature, coefficient, reference scale, observed min and max.
    terms: Vec<(String, f64, f64, f64, f64)>,
}
impl Model {
    fn score(&self, n: f64, q: f64, p: Option<f64>) -> Option<f64> {
        if !n.is_finite() || !q.is_finite() || n < 0. || q < 0. || (self.zero_queue && q != 0.) {
            return None;
        }
        let mut sum = 0.;
        for (feature, w, s, min, max) in &self.terms {
            let x = match feature.as_str() {
                "running_requests" => n,
                "waiting_requests" => q,
                "recent_tpot_seconds" => p?,
                "total_count" => n + q,
                _ => return None,
            };
            if !(*min..=*max).contains(&x) {
                return None;
            }
            sum += w * (x / s).ln_1p();
        }
        Some(100. * sum)
    }
}
#[derive(Deserialize)]
struct Forecast {
    history_samples: usize,
    horizon_seconds: u64,
    intercept: f64,
    weights: [f64; 5],
    mean: [f64; 5],
    scale: [f64; 5],
    threshold: f64,
}
#[derive(Deserialize)]
pub(super) struct Calibration {
    models: HashMap<String, Model>,
    forecast: Forecast,
    bins: [usize; 9],
    p: [[f64; 9]; 3],
}
pub(super) fn calibration() -> Result<&'static Calibration, &'static str> {
    static DATA: once_cell::sync::OnceCell<Calibration> = once_cell::sync::OnceCell::new();
    DATA.get_or_try_init(|| {
        let d: Calibration = serde_json::from_str(include_str!("research.json"))
            .map_err(|_| "invalid calibration JSON")?;
        let f = &d.forecast;
        if d.bins[0] != 0
            || !d.bins.windows(2).all(|w| w[0] < w[1])
            || !d.p.iter().flatten().copied().all(probability)
            || f.history_samples != 6
            || f.horizon_seconds != 10
            || !probability(f.threshold)
            || !f.scale.iter().all(|s| *s > 0.)
            || d.models.is_empty()
            || !d.models.values().all(|m| {
                !m.terms.is_empty()
                    && m.terms.iter().all(|(key, w, scale, min, max)| {
                        matches!(
                            key.as_str(),
                            "running_requests"
                                | "waiting_requests"
                                | "recent_tpot_seconds"
                                | "total_count"
                        ) && *w >= 0.
                            && *scale > 0.
                            && *min >= 0.
                            && min <= max
                    })
            })
        {
            return Err("invalid joint_cache calibration parameters");
        }
        Ok(d)
    })
}
fn prob(data: &Calibration, turn: usize, lag: usize) -> f64 {
    let row = match turn {
        1 => 0,
        2..=4 => 1,
        _ => 2,
    };
    data.p[row][data.bins.partition_point(|&v| v <= lag) - 1]
}

pub(super) type Sample = [f64; 4];
fn forecast(data: &Calibration, h: &[Sample]) -> Option<f64> {
    if h.len() != 6
        || h[5][2] != 0.
        || h.iter().any(|x| {
            x.iter().any(|v| !v.is_finite()) || x[1] < 0. || x[2] < 0. || !probability(x[3])
        })
        || h.windows(2)
            .any(|w| !(0.5..=1.5).contains(&(w[1][0] - w[0][0])))
    {
        return None;
    }
    let [_, n, _, kv] = h[5];
    let x = [
        n,
        kv,
        n - h[0][1],
        kv - h[0][3],
        h.iter().map(|s| s[2]).fold(0., f64::max),
    ];
    let f = &data.forecast;
    let z = f.intercept
        + x.iter()
            .enumerate()
            .map(|(i, v)| f.weights[i] * (v - f.mean[i]) / f.scale[i])
            .sum::<f64>();
    Some(1. / (1. + (-z.clamp(-40., 40.)).exp()))
}
pub(super) fn sample(name: &str, h: &[Sample]) {
    let Ok(data) = calibration() else { return };
    if let Some(p) = forecast(data, h) {
        tracing::info!(
            name,
            p,
            alarm = p >= data.forecast.threshold,
            "shadow_queue_10s"
        )
    }
}
const BLOCK: usize = 1024;
const LIMIT: usize = 2048;
#[derive(Clone)]
pub(super) struct Prompt {
    session: Key,
    turn: usize,
    tokens: usize,
    chain: Vec<Key>,
}
fn chain(ids: &[u32]) -> Vec<Key> {
    let mut keys: Vec<Key> = Vec::new();
    for chunk in ids.chunks_exact(BLOCK) {
        let mut hash = Sha256::new();
        if let Some(prev) = keys.last() {
            hash.update(prev)
        }
        for id in chunk {
            hash.update(id.to_be_bytes())
        }
        keys.push(hash.finalize().into());
    }
    keys
}

struct Event {
    id: u64,
    r: usize,
    session: Key,
    turn: usize,
    blocks: usize,
    chain: Vec<Key>,
    debit: usize,
    visible: bool,
    done: bool,
}
struct Completion {
    backend: usize,
    session: Key,
    chain: Vec<Key>,
    stamp: usize,
}

// Each digest commits to every earlier block. Once two chains differ,
// all later digests differ too. Search only for improvements over best.
fn longest_prefix(valid: &[Key], cached: &[Key], best: usize) -> usize {
    let mut lo = best;
    let mut hi = valid.len().min(cached.len());
    if lo >= hi || valid[lo] != cached[lo] {
        return best;
    }
    lo += 1;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if valid[mid] == cached[mid] {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[derive(Default)]
pub(super) struct History {
    events: VecDeque<Event>,
    volume: [usize; 2],
    // Retain completion order independently from dispatch order.
    completed: VecDeque<Completion>,
    index: usize,
}
#[derive(Debug)]
struct Scores {
    matches: [usize; 2],
    greedy: usize,
    protect: bool,
    gain: [f64; 2],
    own: [f64; 2],
    loss: f64,
    pending: [usize; 2],
    counts: [usize; 2],
    work: [usize; 2],
    fixed: [f64; 2],
    dynamic: [f64; 2],
    first: [f64; 2],
    tokens: [f64; 2],
}
fn winner(scores: [f64; 2]) -> usize {
    usize::from(scores[1] >= scores[0])
}
impl History {
    fn score(&self, data: &Calibration, p: &Prompt, waiting: [f64; 2]) -> Scores {
        let mut matches = [0; 2];
        let valid = &p.chain[..(p.tokens - 1) / BLOCK];
        let mut max_age = 0;
        let mut active = HashSet::new();
        for entry in self.completed.iter().rev() {
            let r = entry.backend;
            let age = self.volume[r] - entry.stamp;
            if r == 0 {
                if age >= 48 {
                    continue;
                }
                if entry.session != p.session && active.insert(entry.session) {
                    max_age = max_age.max(age)
                }
            }
            matches[r] = longest_prefix(valid, &entry.chain, matches[r]);
        }
        let greedy = if matches[0] == matches[1] {
            self.index % 2
        } else {
            usize::from(matches[1] > matches[0])
        };
        let added = p.chain.len() - matches[0];
        let protect = max_age > 0 && added > 0 && max_age + added > 44;
        let mut possible = [0; 2];
        let mut pending = [0; 2];
        let mut counts = [0; 2];
        let mut work = [0; 2];
        let mut pressure = 0;
        let mut last = Vec::new();
        let mut seen = HashSet::new();
        let mut own = [0.; 2];
        for (lag, e) in self.events.iter().rev().enumerate() {
            let r = e.r;
            if seen.insert(e.session) {
                if e.session == p.session {
                    own[r] = 0.5 * prob(data, p.turn, 0)
                } else if r == 0 && e.blocks > 0 {
                    last.push((lag, e, pressure + e.blocks))
                }
            }
            if r == 0 {
                pressure += e.blocks
            }
            if !e.done {
                pending[r] += 1;
                if e.blocks > 0
                    && e.blocks <= p.chain.len()
                    && e.chain[e.blocks - 1] == p.chain[e.blocks - 1]
                {
                    possible[r] = possible[r].max(e.blocks);
                }
                if !e.visible {
                    counts[r] += 1;
                    work[r] += e.debit
                }
            }
        }
        let gain = [0, 1].map(|r| (matches[r] as f64).max(0.75 * possible[r] as f64));
        let d = (p.chain.len() as f64 - gain[0]).max(0.);
        let mut loss = 0.;
        for (lag, e, z) in last {
            let z = z as f64;
            if z < 48. && z + d > 44. && d > 0. {
                loss += prob(data, e.turn, lag) * e.blocks as f64 * ((z + d).min(48.) - z.max(44.))
                    / 4.;
            }
        }
        let load = [0, 1].map(|r| pending[r] as f64 + waiting[r]);
        let denom = (load[0] + load[1]).clamp(2., 8.);
        let base = [0, 1].map(|r| gain[r] + own[r]);
        let score = |v: [usize; 2], scale: f64| {
            [0, 1].map(|r| base[r] - (v[r] as f64 / scale + waiting[r]) / 8. - [loss, 0.][r])
        };
        Scores {
            matches,
            greedy,
            protect,
            gain,
            own,
            loss,
            pending,
            counts,
            work,
            fixed: score(pending, 1.),
            dynamic: [0, 1].map(|r| base[r] - [loss, 0.][r] - load[r] / denom),
            first: score(counts, 1.),
            tokens: score(work, BLOCK as f64),
        }
    }

    fn dispatch(&mut self, id: u64, r: usize, p: &Prompt, gain: f64) {
        if self.events.len() == LIMIT {
            self.events.pop_front();
        }
        self.index += 1;
        self.events.push_back(Event {
            id,
            r,
            session: p.session,
            turn: p.turn,
            blocks: p.chain.len(),
            chain: p.chain.clone(),
            debit: p
                .tokens
                .saturating_sub((BLOCK as f64 * gain) as usize)
                .max(1),
            visible: false,
            done: false,
        });
    }
    fn finish(&mut self, id: u64, success: bool) {
        let Some(i) = self.events.iter().rposition(|e| e.id == id && !e.done) else {
            return;
        };
        if !success {
            self.events.remove(i);
            return;
        }
        let e = &mut self.events[i];
        e.done = true;
        if !e.chain.is_empty() {
            if self.completed.len() == LIMIT {
                self.completed.pop_front();
            }
            self.completed.push_back(Completion {
                backend: e.r,
                session: e.session,
                chain: std::mem::take(&mut e.chain),
                stamp: self.volume[e.r],
            });
            self.volume[e.r] += e.blocks;
        }
    }
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Backend {
    name: String,
    preset: String,
    #[serde(default)]
    forecast_9b: bool,
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Gate {
    risk: [Vec<[f64; 2]>; 2],
    ceiling: f64,
    slack: f64,
}
impl Gate {
    fn joint(&self, load: [Option<f64>; 2], scores: [f64; 2]) -> Option<usize> {
        let a = interpolate(&self.risk[0], load[0]?)?;
        let b = interpolate(&self.risk[1], load[1]?)?;
        if a.min(b) > self.ceiling {
            return None;
        }
        let limit = self.ceiling.min(a.min(b) + self.slack);
        Some(if a > limit {
            1
        } else if b > limit {
            0
        } else {
            winner(scores)
        })
    }
}
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    model: String,
    backends: [Backend; 2],
    manifest: Option<String>,
    gate: Option<Gate>,
}
pub(super) type Input = HashMap<Key, Prompt>;
impl Config {
    pub(super) fn validate(&self) -> Result<Option<Input>, &'static str> {
        let data = calibration()?;
        if self.model.trim().is_empty()
            || self.backends[0].name == self.backends[1].name
            || !self
                .backends
                .iter()
                .all(|b| !b.name.trim().is_empty() && data.models.contains_key(&b.preset))
            || self.gate.as_ref().is_some_and(|g| {
                !probability(g.ceiling)
                    || !probability(g.slack)
                    || !g.risk.iter().all(|v| valid_curve(v))
            })
        {
            return Err("invalid research backend, preset or gate");
        }
        self.manifest
            .as_deref()
            .map(|path| manifest(path).ok_or("invalid joint_cache manifest"))
            .transpose()
    }
    pub(super) fn matches(&self, clients: &[ClientConfig], model: &str) -> bool {
        self.model == model
            && clients.len() == 2
            && self
                .backends
                .iter()
                .all(|b| clients.iter().any(|c| c.name == b.name))
    }
    pub(super) fn predict(&self, name: &str) -> bool {
        self.backends
            .iter()
            .any(|b| b.name == name && b.forecast_9b)
    }
}
#[derive(Deserialize)]
struct Row {
    body: Value,
    session: String,
    turn: usize,
    ids: Vec<u32>,
}
fn fingerprint(body: &Value) -> Option<Key> {
    let messages = body.get("messages")?.as_array()?;
    if messages.is_empty() {
        return None;
    }
    let mut h = Sha256::new();
    h.update(super::template_key(body)?);
    h.update(serde_json::to_vec(messages).ok()?);
    Some(h.finalize().into())
}
fn manifest(path: &str) -> Option<HashMap<Key, Prompt>> {
    use std::io::{BufRead, BufReader, Read};
    let file = std::fs::File::open(path).ok()?;
    const MAX: u64 = 64 * 1024 * 1024;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX {
        return None;
    }
    let mut map = HashMap::new();
    for line in BufReader::new(file.take(MAX + 1)).lines() {
        let row: Row = serde_json::from_str(&line.ok()?).ok()?;
        if row.session.is_empty()
            || row.turn == 0
            || row.ids.is_empty()
            || row.ids.len() > 262144
            || map.len() >= 65536
        {
            return None;
        }
        let p = Prompt {
            session: Sha256::digest(row.session).into(),
            turn: row.turn,
            tokens: row.ids.len(),
            chain: chain(&row.ids),
        };
        if map.insert(fingerprint(&row.body)?, p).is_some() {
            return None;
        }
    }
    (!map.is_empty()).then_some(map)
}
fn lookup(input: &Input, body: &Value, headers: &HeaderMap) -> Option<Prompt> {
    let mut p = input.get(&fingerprint(body)?)?.clone();
    let mut h = Sha256::new();
    for name in ["authorization", "x-api-key", "x-tenant-id"] {
        let v = headers.get(name).map(|x| x.as_bytes()).unwrap_or_default();
        h.update((v.len() as u64).to_be_bytes());
        h.update(v);
    }
    for k in ["cache_salt", "prompt_cache_key"] {
        let bytes = serde_json::to_vec(&body[k]).ok()?;
        h.update((bytes.len() as u64).to_be_bytes());
        h.update(bytes);
    }
    let bind = |key: &mut Key| {
        let mut d = h.clone();
        d.update(*key);
        *key = d.finalize().into()
    };
    bind(&mut p.session);
    p.chain.iter_mut().for_each(bind);
    Some(p)
}

pub(super) fn begin(
    rt: &Arc<Runtime>,
    cfg: &Config,
    actual: &str,
    body: &Value,
    headers: &HeaderMap,
) -> Option<super::Attempt> {
    let data = calibration().ok()?;
    let r = cfg.backends.iter().position(|b| b.name == actual)?;
    let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let prompt = match &rt.input {
        Some(input) => match lookup(input, body, headers) {
            Some(p) => Some(p),
            None => {
                rt.skipped("no_token_record");
                return None;
            }
        },
        None => None,
    };
    let snapshots = [0, 1].map(|j| rt.metrics.get(&cfg.backends[j].name));
    let load = [0, 1].map(|j| {
        let (n, q, p) = snapshots[j]?;
        data.models.get(&cfg.backends[j].preset)?.score(n, q, p)
    });
    let Some(p) = prompt else {
        tracing::info!(id, actual, ?load, ?snapshots, "shadow_load_only");
        return None;
    };
    let Ok(mut state) = rt.history.try_lock() else {
        rt.skipped("research_busy");
        return None;
    };
    if state.events.len() == LIMIT && state.events.front().is_some_and(|e| !e.done) {
        rt.skipped("history_limit");
        return None;
    }
    // Gain and debit are independent of waiting. Preserve observed attempts
    // during metrics gaps but never publish scores using a fabricated queue.
    let waiting = snapshots.map(|s| s.map_or(0., |v| v.1));
    let s = state.score(data, &p, waiting);
    state.dispatch(id, r, &p, s.gain[r]);
    drop(state);
    tracing::info!(id, actual, ?load, ?snapshots, "shadow_load");
    if snapshots.iter().all(Option::is_some) && waiting.iter().all(|v| v.is_finite() && *v >= 0.) {
        let joint = cfg.gate.as_ref().and_then(|g| g.joint(load, s.tokens));
        tracing::info!(id,actual,?joint,greedy=s.greedy,protected=if s.protect{1}else{s.greedy},matches=?s.matches,
            gain=?s.gain,own=?s.own,loss=s.loss,pending=?s.pending,counts=?s.counts,work=?s.work,
            scores=?[s.fixed,s.dynamic,s.first,s.tokens],suggestions=?[s.fixed,s.dynamic,s.first,s.tokens].map(winner),"shadow_reuse");
    } else {
        tracing::info!(id, "shadow_queue_unavailable")
    }
    Some(super::Attempt {
        settled: false,
        runtime: rt.clone(),
        actual: actual.into(),
        id,
        research_tokens: Some(p.tokens),
    })
}
pub(super) fn visible(rt: &Runtime, id: u64) {
    if let Ok(mut state) = rt.history.lock() {
        if let Some(e) = state.events.iter_mut().rev().find(|e| e.id == id) {
            e.visible = true;
        }
    }
}
pub(super) fn finish(rt: &Runtime, id: u64, success: bool) {
    if let Ok(mut state) = rt.history.lock() {
        state.finish(id, success)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn prompt(ids: &[u32]) -> Prompt {
        Prompt {
            session: [1; 32],
            turn: 1,
            tokens: ids.len(),
            chain: chain(ids),
        }
    }

    #[test]
    fn prefix_search_agrees_with_linear_scan() {
        let keys: Vec<Key> = (0..=255).map(|i| [i; 32]).collect();
        for split in 0..=keys.len() {
            let mut cached = keys.clone();
            for key in &mut cached[split..] {
                key[0] ^= 1;
            }
            for len in [0, 1, 2, 3, 7, 16, 127, 255, 256] {
                let valid = &keys[..len];
                let expected = valid
                    .iter()
                    .zip(&cached)
                    .take_while(|(a, b)| a == b)
                    .count();
                for best in [0, len / 2, len] {
                    assert_eq!(longest_prefix(valid, &cached, best), expected.max(best));
                }
            }
        }
    }

    #[test]
    fn completed_prefix_reserves_the_final_token() {
        let data = calibration().unwrap();
        for blocks in [1, 2, 3, 8] {
            for n in (blocks * BLOCK - 1)..=(blocks * BLOCK + 1) {
                let p = prompt(&vec![7; n]);
                let mut h = History::default();
                h.dispatch(1, 0, &p, 0.);
                h.finish(1, true);
                let score = h.score(data, &p, [0.; 2]);
                let expected = (n - 1) / BLOCK;
                assert_eq!(score.matches, [expected, 0], "tokens={n}");
                assert_eq!(score.gain, [expected as f64, 0.]);
                assert_eq!(h.volume, [n / BLOCK, 0]);
            }
        }
    }

    #[test]
    fn longest_shared_prefix_is_per_backend_and_not_additive() {
        let data = calibration().unwrap();
        let mut ids = vec![3; 3 * BLOCK + 1];
        let mut h = History::default();
        h.dispatch(1, 0, &prompt(&ids), 0.);
        h.dispatch(2, 1, &prompt(&ids[..BLOCK]), 0.);
        h.finish(2, true);
        h.finish(1, true);
        h.dispatch(3, 0, &prompt(&ids[..BLOCK]), 0.);
        h.finish(3, true);
        let score = |ids: &[u32]| h.score(data, &prompt(ids), [0.; 2]).matches;
        assert_eq!(score(&ids[..2 * BLOCK + 1]), [2, 1]);
        ids[2 * BLOCK] = 4;
        assert_eq!(score(&ids), [2, 1]);
        ids[0] = 4;
        assert_eq!(score(&ids), [0, 0]);
    }

    #[test]
    fn failed_or_expired_prefixes_cannot_supply_partial_hits() {
        let data = calibration().unwrap();
        let p = prompt(&vec![5; 2 * BLOCK]);
        let mut h = History::default();
        h.dispatch(1, 1, &p, 0.);
        h.finish(1, false);
        h.dispatch(2, 0, &p, 0.);
        h.finish(2, true);
        h.finish(2, true);
        assert_eq!(h.volume, [2, 0]);
        h.volume[0] = 47;
        assert_eq!(h.score(data, &p, [0.; 2]).matches, [1, 0]);
        h.volume[0] = 48;
        assert_eq!(h.score(data, &p, [0.; 2]).matches, [0, 0]);
    }

    #[test]
    fn frozen_scores_and_domain() {
        let m = &calibration().unwrap().models["N_Q_TPOT"];
        assert!((m.score(15., 3., Some(0.1)).unwrap() - 123.49285002424834).abs() < 1e-10);
        assert!(m.score(15., 10., Some(0.1)).is_none());
        assert!(m.score(15., 0., None).is_none());
        assert!(calibration().unwrap().models["B"]
            .score(50., 1., Some(0.05))
            .is_none());
        assert!(
            (calibration().unwrap().models["N_plus_Q"]
                .score(16., 3., None)
                .unwrap()
                - 140.8012317674387)
                .abs()
                < 1e-10
        );
        let mut h = std::array::from_fn::<_, 6, _>(|i| {
            [i as f64, (10 + i) as f64, 0., 0.05 + i as f64 / 1000.]
        });
        assert!(
            (forecast(calibration().unwrap(), &h).unwrap() - 5.727983185872364e-6).abs() < 1e-14
        );
        h[5][2] = 1.;
        assert!(forecast(calibration().unwrap(), &h).is_none());
        h[5] = [13., 15., 0., 0.055];
        assert!(forecast(calibration().unwrap(), &h).is_none());
    }
    #[test]
    fn work_and_prefix_lifetimes() {
        let mut h = History::default();
        let mut p = Prompt {
            session: [1; 32],
            tokens: 1024,
            turn: 1,
            chain: chain(&[0; 1024]),
        };
        assert_eq!(
            p.chain[0],
            [
                173, 127, 172, 178, 88, 111, 198, 233, 102, 192, 4, 215, 209, 209, 107, 2, 79, 88,
                5, 255, 124, 180, 124, 122, 133, 218, 189, 139, 72, 137, 44, 167
            ]
        );
        h.dispatch(1, 0, &p, 0.);
        let s = h.score(calibration().unwrap(), &p, [0.; 2]);
        assert_eq!(s.gain, [0.75, 0.]);
        assert_eq!(s.work, [1024, 0]);
        h.events[0].visible = true;
        let s = h.score(calibration().unwrap(), &p, [0.; 2]);
        assert_eq!(s.pending, [1, 0]);
        assert_eq!(s.work, [0, 0]);
        h.finish(1, true);
        assert_eq!(h.score(calibration().unwrap(), &p, [0.; 2]).matches, [0, 0]);
        p.tokens += 1;
        assert_eq!(h.score(calibration().unwrap(), &p, [0.; 2]).matches, [1, 0]);
        h.dispatch(2, 1, &p, 0.);
        h.finish(2, false);
        h.volume[0] = 48;
        assert_eq!(h.score(calibration().unwrap(), &p, [0.; 2]).matches, [0, 0]);
    }
    #[test]
    fn loss_and_gate() {
        let mut h = History::default();
        let mut p = Prompt {
            session: [0; 32],
            tokens: 44 * BLOCK,
            turn: 1,
            chain: vec![[1; 32]; 44],
        };
        h.dispatch(1, 0, &p, 0.);
        p.session = [2; 32];
        p.tokens = 2 * BLOCK;
        p.chain = vec![[2; 32]; 2];
        let s = h.score(calibration().unwrap(), &p, [0.; 2]);
        assert!((s.loss - 22. * 0.7955094805822636).abs() < 1e-10);
        assert_eq!(
            prob(calibration().unwrap(), 5, 128),
            calibration().unwrap().p[2][8]
        );
        let g = Gate {
            risk: [0, 1].map(|_| vec![[0., 0.], [100., 1.]]),
            ceiling: 0.5,
            slack: 0.1,
        };
        assert_eq!(g.joint([Some(20.), Some(42.)], [0., 9.]), Some(0));
        assert_eq!(g.joint([Some(20.), Some(22.)], [0., 9.]), Some(1));
        assert_eq!(g.joint([None, Some(22.)], [0., 9.]), None);
        assert_eq!(g.joint([Some(60.), Some(70.)], [0., 9.]), None);
    }

    #[test]
    fn manifest_miss_and_lock_contention_never_enter_history() {
        let mut cfg:super::super::Settings=serde_yaml::from_str("mode: shadow\nresearch: {model: demo, backends: [{name: a, preset: A}, {name: b, preset: B}]}").unwrap();
        let body = serde_json::json!({"messages":[{"role":"user","content":"test"}]});
        let key = fingerprint(&body).unwrap();
        Arc::get_mut(&mut cfg.0).unwrap().input = Some(HashMap::from([(
            key,
            Prompt {
                session: [0; 32],
                turn: 1,
                tokens: 10,
                chain: vec![],
            },
        )]));
        let rt = &cfg.0;
        let headers = HeaderMap::new();
        let h = rt.history.lock().unwrap();
        assert!(rt.begin("a", &Value::Null, &headers).is_none());
        assert!(rt.begin("a", &body, &headers).is_none());
        assert!(h.events.is_empty());
        assert_eq!(rt.dropped.load(std::sync::atomic::Ordering::Relaxed), 2);
        drop(h);
        let a = rt.begin("a", &body, &headers).unwrap();
        drop(a);
        assert!(rt.history.lock().unwrap().events.is_empty());
    }
}
