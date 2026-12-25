use dashmap::DashMap;
use once_cell::sync::Lazy;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// 滑动窗口样本：(值, 权重, 入窗时间)。
///
/// 权重用于“按时间加权”的均值，TPS 窗口把权重设为请求的 decode 时长，
/// 这样 `avg()` 等价于 `sum(tokens) / sum(decode_secs)`，而不是逐请求算术平均；
/// 其余窗口以权重 1 入窗，退化为普通算术平均。
type Sample = (f64, f64, Instant);

struct SlidingWindow {
    window_duration: Duration,
    data: Mutex<VecDeque<Sample>>,
}

fn prune_expired(data: &mut VecDeque<Sample>, now: Instant, window_duration: Duration) {
    while let Some((_, _, timestamp)) = data.front() {
        if now.duration_since(*timestamp) >= window_duration {
            data.pop_front();
        } else {
            break;
        }
    }
}

impl SlidingWindow {
    fn new(window_duration: Duration) -> Self {
        Self {
            window_duration,
            data: Mutex::new(VecDeque::new()),
        }
    }

    fn push(&self, value: f64) {
        self.push_weighted(value, 1.0);
    }

    fn push_weighted(&self, value: f64, weight: f64) {
        // 非有限值或非正权重会污染均值，直接忽略。
        if !value.is_finite() || !weight.is_finite() || weight <= 0.0 {
            return;
        }
        let mut data = self.data.lock().unwrap();
        let now = Instant::now();

        // 移除过期数据（按时间窗口）
        prune_expired(&mut data, now, self.window_duration);

        data.push_back((value, weight, now));
    }

    fn max(&self) -> f64 {
        let mut data = self.data.lock().unwrap();
        let now = Instant::now();

        // 先清理过期数据
        prune_expired(&mut data, now, self.window_duration);

        data.iter().map(|(v, _, _)| *v).fold(f64::NAN, f64::max)
    }

    fn avg(&self) -> f64 {
        let mut data = self.data.lock().unwrap();
        let now = Instant::now();

        // 先清理过期数据
        prune_expired(&mut data, now, self.window_duration);

        let mut weighted_sum = 0.0;
        let mut weight_sum = 0.0;
        for (value, weight, _) in data.iter() {
            weighted_sum += value * weight;
            weight_sum += weight;
        }
        if weight_sum <= 0.0 {
            return 0.0;
        }
        weighted_sum / weight_sum
    }

    fn count(&self) -> usize {
        let mut data = self.data.lock().unwrap();
        let now = Instant::now();

        prune_expired(&mut data, now, self.window_duration);

        data.len()
    }
}

type WindowMap = DashMap<String, SlidingWindow>;

static TTFT_WINDOWS_1M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static TTFT_WINDOWS_10M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static TTFT_WINDOWS_1H: Lazy<WindowMap> = Lazy::new(|| DashMap::new());

static LATENCY_WINDOWS_1M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static LATENCY_WINDOWS_10M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static LATENCY_WINDOWS_1H: Lazy<WindowMap> = Lazy::new(|| DashMap::new());

static TPS_WINDOWS_1M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static TPS_WINDOWS_10M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static TPS_WINDOWS_1H: Lazy<WindowMap> = Lazy::new(|| DashMap::new());

static RPS_WINDOWS_1M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static RPS_WINDOWS_10M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static RPS_WINDOWS_1H: Lazy<WindowMap> = Lazy::new(|| DashMap::new());

static ACTIVE_WINDOWS_1M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static ACTIVE_WINDOWS_10M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static ACTIVE_WINDOWS_1H: Lazy<WindowMap> = Lazy::new(|| DashMap::new());

static SUCCESS_WINDOWS_1M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static SUCCESS_WINDOWS_10M: Lazy<WindowMap> = Lazy::new(|| DashMap::new());
static SUCCESS_WINDOWS_1H: Lazy<WindowMap> = Lazy::new(|| DashMap::new());

static SUCCESS_WINDOW_OVERALL: Lazy<SlidingWindow> =
    Lazy::new(|| SlidingWindow::new(Duration::from_secs(3600)));

fn make_key(model: &str, backend: &str) -> String {
    format!("{}:{}", model, backend)
}

fn get_or_create_window(map: &WindowMap, key: &str, window_duration: Duration) {
    if !map.contains_key(key) {
        map.entry(key.to_string())
            .or_insert_with(|| SlidingWindow::new(window_duration));
    }
}

fn get_window_ref<'a>(
    map: &'a WindowMap,
    key: &str,
) -> dashmap::mapref::one::Ref<'a, String, SlidingWindow> {
    map.get(key).unwrap()
}

pub fn update_ttft_windows(value: f64, model: &str, backend: &str) {
    let key = make_key(model, backend);
    get_or_create_window(&TTFT_WINDOWS_1M, &key, Duration::from_secs(60));
    get_window_ref(&TTFT_WINDOWS_1M, &key).push(value);
    get_or_create_window(&TTFT_WINDOWS_10M, &key, Duration::from_secs(600));
    get_window_ref(&TTFT_WINDOWS_10M, &key).push(value);
    get_or_create_window(&TTFT_WINDOWS_1H, &key, Duration::from_secs(3600));
    get_window_ref(&TTFT_WINDOWS_1H, &key).push(value);
}

pub fn update_latency_windows(value: f64, model: &str, backend: &str) {
    let key = make_key(model, backend);
    get_or_create_window(&LATENCY_WINDOWS_1M, &key, Duration::from_secs(60));
    get_window_ref(&LATENCY_WINDOWS_1M, &key).push(value);
    get_or_create_window(&LATENCY_WINDOWS_10M, &key, Duration::from_secs(600));
    get_window_ref(&LATENCY_WINDOWS_10M, &key).push(value);
    get_or_create_window(&LATENCY_WINDOWS_1H, &key, Duration::from_secs(3600));
    get_window_ref(&LATENCY_WINDOWS_1H, &key).push(value);
}

/// 写入一个 TPS 样本。
///
/// `decode_secs` 是本次请求的计时窗口（流式为首 token→末 token，非流式为
/// 整请求耗时），同时作为加权平均的权重：
/// `sum(tps * decode_secs) / sum(decode_secs) == sum(tokens) / sum(decode_secs)`。
/// 这样长请求按实际占用时间贡献权重，短样本不会因为“一样算一个样本”而
/// 放大成上千 TPS 的窗口均值。
pub fn update_tps_windows(value: f64, decode_secs: f64, model: &str, backend: &str) {
    let key = make_key(model, backend);
    get_or_create_window(&TPS_WINDOWS_1M, &key, Duration::from_secs(60));
    get_window_ref(&TPS_WINDOWS_1M, &key).push_weighted(value, decode_secs);
    get_or_create_window(&TPS_WINDOWS_10M, &key, Duration::from_secs(600));
    get_window_ref(&TPS_WINDOWS_10M, &key).push_weighted(value, decode_secs);
    get_or_create_window(&TPS_WINDOWS_1H, &key, Duration::from_secs(3600));
    get_window_ref(&TPS_WINDOWS_1H, &key).push_weighted(value, decode_secs);
}

pub fn update_active_windows(value: f64, model: &str, backend: &str) {
    let key = make_key(model, backend);
    get_or_create_window(&ACTIVE_WINDOWS_1M, &key, Duration::from_secs(60));
    get_window_ref(&ACTIVE_WINDOWS_1M, &key).push(value);
    get_or_create_window(&ACTIVE_WINDOWS_10M, &key, Duration::from_secs(600));
    get_window_ref(&ACTIVE_WINDOWS_10M, &key).push(value);
    get_or_create_window(&ACTIVE_WINDOWS_1H, &key, Duration::from_secs(3600));
    get_window_ref(&ACTIVE_WINDOWS_1H, &key).push(value);
}

pub fn update_success_windows(success: bool, model: &str, backend: &str) {
    let key = make_key(model, backend);
    let value = if success { 1.0 } else { 0.0 };
    get_or_create_window(&SUCCESS_WINDOWS_1M, &key, Duration::from_secs(60));
    get_window_ref(&SUCCESS_WINDOWS_1M, &key).push(value);
    get_or_create_window(&SUCCESS_WINDOWS_10M, &key, Duration::from_secs(600));
    get_window_ref(&SUCCESS_WINDOWS_10M, &key).push(value);
    get_or_create_window(&SUCCESS_WINDOWS_1H, &key, Duration::from_secs(3600));
    get_window_ref(&SUCCESS_WINDOWS_1H, &key).push(value);
}

pub fn get_ttft_1m_avg(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TTFT_WINDOWS_1M.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}

pub fn get_ttft_1m_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TTFT_WINDOWS_1M.get(&key).map(|w| w.max()).unwrap_or(0.0)
}
pub fn get_ttft_10m_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TTFT_WINDOWS_10M.get(&key).map(|w| w.max()).unwrap_or(0.0)
}
pub fn get_ttft_1h_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TTFT_WINDOWS_1H.get(&key).map(|w| w.max()).unwrap_or(0.0)
}

pub fn get_latency_1m_avg(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    LATENCY_WINDOWS_1M.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}

pub fn get_latency_1m_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    LATENCY_WINDOWS_1M.get(&key).map(|w| w.max()).unwrap_or(0.0)
}
pub fn get_latency_10m_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    LATENCY_WINDOWS_10M
        .get(&key)
        .map(|w| w.max())
        .unwrap_or(0.0)
}
pub fn get_latency_1h_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    LATENCY_WINDOWS_1H.get(&key).map(|w| w.max()).unwrap_or(0.0)
}

pub fn get_tps_1m_avg(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TPS_WINDOWS_1M.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}
pub fn get_tps_10m_avg(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TPS_WINDOWS_10M.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}
pub fn get_tps_1h_avg(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    TPS_WINDOWS_1H.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}

pub fn get_active_1m_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    ACTIVE_WINDOWS_1M.get(&key).map(|w| w.max()).unwrap_or(0.0)
}
pub fn get_active_10m_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    ACTIVE_WINDOWS_10M.get(&key).map(|w| w.max()).unwrap_or(0.0)
}
pub fn get_active_1h_max(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    ACTIVE_WINDOWS_1H.get(&key).map(|w| w.max()).unwrap_or(0.0)
}

pub fn get_success_1m(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    SUCCESS_WINDOWS_1M.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}
pub fn get_success_10m(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    SUCCESS_WINDOWS_10M
        .get(&key)
        .map(|w| w.avg())
        .unwrap_or(0.0)
}
pub fn get_success_1h(model: &str, backend: &str) -> f64 {
    let key = make_key(model, backend);
    SUCCESS_WINDOWS_1H.get(&key).map(|w| w.avg()).unwrap_or(0.0)
}

pub fn update_success_overall(success: bool) {
    SUCCESS_WINDOW_OVERALL.push(if success { 1.0 } else { 0.0 });
}

pub fn get_success_overall() -> f64 {
    SUCCESS_WINDOW_OVERALL.avg()
}

pub fn update_rps_windows(endpoint: &str) {
    get_or_create_window(&RPS_WINDOWS_1M, endpoint, Duration::from_secs(60));
    RPS_WINDOWS_1M.get(endpoint).unwrap().push(1.0);
    get_or_create_window(&RPS_WINDOWS_10M, endpoint, Duration::from_secs(600));
    RPS_WINDOWS_10M.get(endpoint).unwrap().push(1.0);
    get_or_create_window(&RPS_WINDOWS_1H, endpoint, Duration::from_secs(3600));
    RPS_WINDOWS_1H.get(endpoint).unwrap().push(1.0);
}

fn get_rps(window: &WindowMap, endpoint: &str, window_secs: f64) -> f64 {
    window
        .get(endpoint)
        .map(|w| w.count() as f64 / window_secs)
        .unwrap_or(0.0)
}

pub fn get_rps_1m(endpoint: &str) -> f64 {
    get_rps(&RPS_WINDOWS_1M, endpoint, 60.0)
}

pub fn get_rps_10m(endpoint: &str) -> f64 {
    get_rps(&RPS_WINDOWS_10M, endpoint, 600.0)
}

pub fn get_rps_1h(endpoint: &str) -> f64 {
    get_rps(&RPS_WINDOWS_1H, endpoint, 3600.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_avg_is_token_time_ratio_not_per_request_mean() {
        let window = SlidingWindow::new(Duration::from_secs(60));
        // 20 tokens / 0.01s = 2000 tok/s 的极短样本，权重 0.01s。
        window.push_weighted(2000.0, 0.01);
        // 200 tokens / 5s = 40 tok/s 的正常样本，权重 5s。
        window.push_weighted(40.0, 5.0);

        // 逐请求算术平均是 (2000 + 40) / 2 = 1020；
        // 按 decode 时长加权是 (2000*0.01 + 40*5) / 5.01 ≈ 43.9。
        let avg = window.avg();
        assert!((avg - 43.912_175_648_702_6).abs() < 1e-9, "avg = {avg}");
    }

    #[test]
    fn unweighted_push_keeps_arithmetic_mean() {
        let window = SlidingWindow::new(Duration::from_secs(60));
        window.push(1.0);
        window.push(3.0);
        assert!((window.avg() - 2.0).abs() < 1e-9);
    }

    #[test]
    fn invalid_samples_are_ignored() {
        let window = SlidingWindow::new(Duration::from_secs(60));
        window.push_weighted(f64::NAN, 1.0);
        window.push_weighted(10.0, 0.0);
        window.push_weighted(10.0, -1.0);
        assert_eq!(window.count(), 0);
        assert_eq!(window.avg(), 0.0);
    }
}
