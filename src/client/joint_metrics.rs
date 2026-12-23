//! Metrics owned by a single joint_cache configuration. No reads from ENGINE.
use super::{research, ClientConfig};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::{Duration, Instant},
};
type Values = (f64, f64, Option<f64>);
#[derive(Default)]
struct Target {
    last: Mutex<Option<(Instant, Values)>>,
    disabled: AtomicBool,
    interval: u64,
}
#[derive(Default)]
pub(super) struct Probes(Mutex<HashMap<String, Arc<Target>>>);
impl Probes {
    // Never resurrect history collected before the engine disabled caching.
    // A new config generation starts with empty history and fresh probes.
    pub(super) fn cache_disabled(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .any(|t| t.disabled.load(Ordering::Acquire))
    }

    pub(super) fn get(&self, name: &str) -> Option<Values> {
        let targets = self.0.lock().ok()?;
        let target = targets.get(name)?;
        let (at, values) = (*target.last.lock().ok()?)?;
        (at.elapsed() <= Duration::from_secs(3 * target.interval)).then_some(values)
    }
    pub(super) fn start(&self, c: &ClientConfig, predict: bool) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut targets = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if targets.contains_key(&c.name) {
            return;
        }
        let base = c.base_url.trim_end_matches('/');
        let url = format!("{}/metrics", base.strip_suffix("/v1").unwrap_or(base));
        let interval = if predict { 1 } else { 8 };
        let t = Arc::new(Target {
            interval,
            ..Default::default()
        });
        let weak = Arc::downgrade(&t);
        targets.insert(c.name.clone(), t);
        handle.spawn(poll(weak, c.name.clone(), url, interval));
    }
}
#[derive(Default)]
struct Raw {
    running: Option<f64>,
    waiting: Option<f64>,
    kv: Option<f64>,
    disabled: bool,
    sum: Option<f64>,
    count: Option<f64>,
}
impl Raw {
    fn parse(text: &str) -> Option<Self> {
        let mut r = Self::default();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let key = line.split(['{', ' ', '\t']).next()?;
            if key == "vllm:cache_config_info" {
                let lower = line.to_ascii_lowercase();
                r.disabled |= lower.contains("enable_prefix_caching=\"false\"")
                    || lower.contains("enable_prefix_caching=false");
                continue;
            }
            let slot = match key {
                "vllm:num_requests_running" | "sglang:num_running_reqs" => &mut r.running,
                "vllm:num_requests_waiting" | "sglang:num_queue_reqs" => &mut r.waiting,
                "vllm:request_time_per_output_token_seconds_sum" => &mut r.sum,
                "vllm:request_time_per_output_token_seconds_count" => &mut r.count,
                "vllm:kv_cache_usage_perc" | "vllm:gpu_cache_usage_perc" | "sglang:token_usage" => {
                    &mut r.kv
                }
                _ => continue,
            };
            let tail = &line[key.len()..];
            let tail = if tail.starts_with('{') {
                tail.rsplit_once('}')?.1
            } else {
                tail
            };
            let x = tail.split_whitespace().next()?.parse::<f64>().ok()?;
            if !x.is_finite() || x < 0. {
                return None;
            }
            let old = slot.unwrap_or(0.);
            *slot = Some(if key.ends_with("_perc") || key == "sglang:token_usage" {
                old.max(x)
            } else {
                old + x
            });
        }
        if !r.disabled {
            r.running?;
            r.waiting?;
        }
        Some(r)
    }
    fn tpot(&self, prev: &Self) -> Option<f64> {
        let n = self.count? - prev.count?;
        let sum = self.sum? - prev.sum?;
        (n > 0. && sum > 0.).then(|| sum / n)
    }
}
async fn fetch(client: &reqwest::Client, url: &str) -> Option<Raw> {
    let mut res = client.get(url).send().await.ok()?.error_for_status().ok()?;
    let mut bytes = Vec::new();
    while let Some(chunk) = res.chunk().await.ok()? {
        if bytes.len() + chunk.len() > 4 * 1024 * 1024 {
            return None;
        }
        bytes.extend_from_slice(&chunk);
    }
    Raw::parse(std::str::from_utf8(&bytes).ok()?)
}
async fn poll(target: Weak<Target>, name: String, url: String, interval: u64) {
    let client = loop {
        if target.strong_count() == 0 {
            return;
        }
        let Ok(client) = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(900))
            .build()
        else {
            tracing::warn!(name, "joint_cache_probe_init_failed");
            tokio::time::sleep(Duration::from_secs(30)).await;
            continue;
        };
        break client;
    };
    let mut timer = tokio::time::interval(Duration::from_secs(interval));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let start = Instant::now();
    let mut history = VecDeque::new();
    let mut previous = None;
    loop {
        timer.tick().await;
        let Some(t) = target.upgrade() else { return };
        let raw = fetch(&client, &url).await;
        let now = Instant::now();
        let values = raw.as_ref().and_then(|r| {
            if r.disabled && !t.disabled.swap(true, Ordering::AcqRel) {
                tracing::warn!(name, "joint_cache_prefix_disabled_until_reload");
            }
            let n = r.running?;
            let q = r.waiting?;
            if interval == 1 {
                if let Some(kv) = r.kv {
                    if history.len() == 6 {
                        history.pop_front();
                    }
                    history.push_back([now.duration_since(start).as_secs_f64(), n, q, kv]);
                    research::sample(&name, history.make_contiguous());
                } else {
                    history.clear()
                }
            }
            Some((now, (n, q, previous.as_ref().and_then(|old| r.tpot(old)))))
        });
        if values.is_none() {
            history.clear()
        }
        *t.last.lock().unwrap_or_else(|e| e.into_inner()) = values;
        previous = if values.is_some() { raw } else { None };
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn per_request_tpot_excludes_itl_and_counter_resets() {
        let parse = |sum, n| {
            Raw::parse(&format!("vllm:num_requests_running{{model=\"a b\"}} 2\nvllm:num_requests_waiting 0\nvllm:request_time_per_output_token_seconds_sum {sum}\nvllm:request_time_per_output_token_seconds_count {n}\nvllm:inter_token_latency_seconds_sum 500")).unwrap()
        };
        let a = parse(2., 10);
        let b = parse(2.1, 12);
        assert_eq!(a.running, Some(2.));
        assert!((b.tpot(&a).unwrap() - 0.05).abs() < 1e-9);
        assert!(a.tpot(&b).is_none());
        assert!(Raw::parse("vllm:num_requests_running 1").is_none());
    }

    #[test]
    fn explicit_disable_is_conservative_across_engines() {
        let info="vllm:cache_config_info{enable_prefix_caching=\"False\"} 1\nvllm:cache_config_info{enable_prefix_caching=\"True\"} 1";
        assert!(Raw::parse(info).unwrap().disabled);
        let probes = Probes::default();
        let t = Arc::new(Target::default());
        probes.0.lock().unwrap().insert("small".into(), t.clone());
        assert!(!probes.cache_disabled());
        t.disabled.store(true, Ordering::Release);
        assert!(probes.cache_disabled());
        assert!(!Probes::default().cache_disabled());
    }
}
