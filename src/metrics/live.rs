//! 实时监控数据（供 /dashboard 3D 面板使用）。
//!
//! 设计约束：**不能影响网关主链路性能**。
//! - 没有面板订阅、且最近 10s 内没人拉过快照时，所有 emit 都是「一次原子读 + 返回」；
//! - 采样在独立 tokio 任务里每 2s 跑一次，只读 `prometheus::gather()` 的 proto 数据；
//! - 环形缓冲有固定上限，事件只保留最近 200 条。

use once_cell::sync::Lazy;
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Mutex;

const RECENT_CAP: usize = 200;
const IDLE_AFTER_MS: i64 = 10_000;
const SAMPLE_MS: i64 = 2_000;
const RATE_WINDOW_MS: i64 = 60_000;
const PCT_WINDOW_MS: i64 = 300_000;

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// 最近 60s 的请求开始事件（驱动面板飞船）
#[derive(Clone, Debug, Serialize)]
pub struct StartMeta {
    pub ts_ms: i64,
    pub model: String,
    pub backend: String,
    /// 接口格式：chat.completions / messages / responses / embeddings ...
    pub format: &'static str,
    /// 命中的路由键数量（路由决策的直接产物，零额外成本）
    pub routing_hits: usize,
}
static RECENT_STARTS: Lazy<Mutex<VecDeque<StartMeta>>> =
    Lazy::new(|| Mutex::new(VecDeque::with_capacity(RECENT_CAP)));
static LAST_READ: AtomicI64 = AtomicI64::new(0);
/// 由采样器每 2s 更新的近似当前时间，热路径上避免取系统时钟。
static NOW_MS: AtomicI64 = AtomicI64::new(0);

/// 有人在看面板吗？（订阅者存在，或最近 10s 拉过快照）
#[inline]
pub fn active() -> bool {
    NOW_MS.load(Ordering::Relaxed) - LAST_READ.load(Ordering::Relaxed) < IDLE_AFTER_MS
}

/// 分发时刻就能确定、且零成本获得的请求标签。
#[derive(Clone, Copy, Debug)]
pub struct StartTag {
    /// 接口格式：由 `RequestPayload::get_endpoint()` 直接映射，不读请求体
    pub format: &'static str,
    /// 命中的路由键数量
    pub routing_hits: usize,
}

impl StartTag {
    /// 从 `get_endpoint()` 的返回值映射接口格式（纯 match，无分配）。
    pub fn from_endpoint(endpoint: Option<&str>, routing_hits: usize) -> Self {
        let format = match endpoint {
            Some("chat/completions") => "chat.completions",
            Some("completions") => "completions",
            Some("messages") => "messages",
            Some("responses") => "responses",
            Some("embeddings") => "embeddings",
            Some("rerank") => "rerank",
            Some("score") => "score",
            Some("classify") => "classify",
            Some("systemone") => "systemone",
            Some("audio/transcriptions") => "audio.transcriptions",
            Some("audio/translations") => "audio.translations",
            Some(_) => "other", // 未知 endpoint 归到固定类别，保持 &'static str
            None => "unknown",
        };
        Self {
            format,
            routing_hits,
        }
    }
}

/// 请求开始（调度器选定后端、发起上游请求之前调用）。
///
/// 只记录**分发时刻已经存在**的信息：时间、模型、后端、接口格式、路由命中数。
/// 全部零额外成本——不读请求体、不遍历消息、不做字符串拼接。
#[inline]
pub fn emit_start(model: &str, backend: &str, tag: StartTag) {
    if !active() {
        return;
    }
    let start = StartMeta {
        ts_ms: now_ms(),
        model: model.to_string(),
        backend: backend.to_string(),
        format: tag.format,
        routing_hits: tag.routing_hits,
    };
    if let Ok(mut buf) = RECENT_STARTS.lock() {
        if buf.len() >= RECENT_CAP {
            buf.pop_front();
        }
        buf.push_back(start);
    }
}

fn recent_starts(since_ms: i64) -> Vec<StartMeta> {
    let Ok(buf) = RECENT_STARTS.lock() else {
        return Vec::new();
    };
    buf.iter()
        .filter(|m| m.ts_ms >= since_ms)
        .cloned()
        .collect()
}

// ---------------------------------------------------------------------------
// 采样器
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fam {
    Requests,
    Active,
    Errors,
    Tokens,
    Tps,
    TtftBucket,
    LatBucket,
    Health,
}

struct Sample {
    ts: i64,
    values: HashMap<String, f64>,
    caps: HashMap<String, f64>,
}

fn key(fam: Fam, model: &str, backend: &str, extra: &str, le: f64) -> String {
    format!("{:?}\u{1}{model}\u{1}{backend}\u{1}{extra}\u{1}{le}", fam)
}

fn split_key(k: &str) -> (String, String, String, String, f64) {
    let mut it = k.split('\u{1}');
    let _fam = it.next().unwrap_or_default();
    let model = it.next().unwrap_or_default().to_string();
    let backend = it.next().unwrap_or_default().to_string();
    let extra = it.next().unwrap_or_default().to_string();
    let le = it.next().unwrap_or("0").parse::<f64>().unwrap_or(0.0);
    (model, backend, extra, String::new(), le)
}

fn flatten() -> (HashMap<String, f64>, HashMap<String, f64>) {
    use prometheus::proto::MetricType;
    let mut values: HashMap<String, f64> = HashMap::new();
    let mut caps: HashMap<String, f64> = HashMap::new();
    for mf in prometheus::gather() {
        let name = mf.get_name();
        for m in mf.get_metric() {
            let labels: HashMap<&str, &str> = m
                .get_label()
                .iter()
                .map(|l| (l.get_name(), l.get_value()))
                .collect();
            let model = labels.get("model").copied().unwrap_or("");
            let backend = labels.get("backend").copied().unwrap_or("");
            match name {
                "gpt_api_requests_total" => {
                    let status = labels.get("status").copied().unwrap_or("");
                    let v = m.get_counter().get_value();
                    *values
                        .entry(key(Fam::Requests, model, backend, status, 0.0))
                        .or_default() += v;
                }
                "gpt_api_active_requests" => {
                    let v = m.get_gauge().get_value();
                    *values
                        .entry(key(Fam::Active, model, backend, "", 0.0))
                        .or_default() += v;
                }
                "gpt_api_active_requests_1h_max" => {
                    let v = m.get_gauge().get_value();
                    *caps
                        .entry(key(Fam::Active, model, backend, "", 0.0))
                        .or_default() += v;
                }
                "gpt_api_errors_total" => {
                    let ty = labels.get("error_type").copied().unwrap_or("");
                    let v = m.get_counter().get_value();
                    *values
                        .entry(key(Fam::Errors, model, backend, ty, 0.0))
                        .or_default() += v;
                }
                "gpt_api_tokens_total" => {
                    let ty = labels.get("type").copied().unwrap_or("");
                    let v = m.get_counter().get_value();
                    *values
                        .entry(key(Fam::Tokens, model, backend, ty, 0.0))
                        .or_default() += v;
                }
                "gpt_api_tps_1m_avg" => {
                    let v = m.get_gauge().get_value();
                    values
                        .entry(key(Fam::Tps, model, backend, "", 0.0))
                        .or_insert(v);
                }
                // 熔断健康度：1 可接流量（closed/disabled），0 冷却中或半开。
                // 模型级状态只统计可接流量的后端，避免熔断实例的旧 TPS/TTFT
                // 或错误率继续污染整个模型的面板数值。
                "gpt_api_model_backend_health" => {
                    if !model.is_empty() && !backend.is_empty() {
                        values.insert(
                            key(Fam::Health, model, backend, "", 0.0),
                            m.get_gauge().get_value(),
                        );
                    }
                }
                // keyword 冷启动等场景下模型维度可能还没出现，用后端兜底。
                "gpt_api_backend_health" => {
                    if !backend.is_empty() {
                        values.insert(
                            key(Fam::Health, "", backend, "", 0.0),
                            m.get_gauge().get_value(),
                        );
                    }
                }
                // 注意：prometheus::gather() 里的家族名**不带** `_bucket` 后缀，
                // 且 `le` 不在标签里，而在每个 bucket 的 upper_bound 上。
                "gpt_api_ttft_seconds" => {
                    for b in m.get_histogram().get_bucket() {
                        values.insert(
                            key(Fam::TtftBucket, model, backend, "", b.get_upper_bound()),
                            b.get_cumulative_count() as f64,
                        );
                    }
                }
                "gpt_api_latency_seconds" => {
                    for b in m.get_histogram().get_bucket() {
                        values.insert(
                            key(Fam::LatBucket, model, backend, "", b.get_upper_bound()),
                            b.get_cumulative_count() as f64,
                        );
                    }
                }
                _ => {
                    let _ = MetricType::COUNTER;
                }
            }
        }
    }
    (values, caps)
}

fn quantile(buckets: &[(f64, f64)], p: f64) -> Option<f64> {
    // 取所有桶里的最大累积值：即使 +Inf 桶缺失、顺序异常或为 0，
    // 也不会把总样本数算成 0 而整体返回 None
    let total = buckets.iter().map(|b| b.1).fold(0.0, f64::max);
    if total <= 0.0 {
        return None;
    }
    let target = total * p;
    let mut prev_le = 0.0;
    let mut prev_c = 0.0;
    for &(le, c) in buckets {
        if c >= target {
            if !le.is_finite() {
                return Some(prev_le);
            }
            let span = c - prev_c;
            let frac = if span > 0.0 {
                (target - prev_c) / span
            } else {
                0.0
            };
            return Some(prev_le + frac * (le - prev_le));
        }
        if le.is_finite() {
            prev_le = le;
        }
        prev_c = c;
    }
    Some(prev_le)
}

fn pct_buckets(
    oldest: &HashMap<String, f64>,
    newest: &HashMap<String, f64>,
    fam: Fam,
    model: &str,
    only_backends: Option<&HashSet<String>>,
) -> Vec<(f64, f64)> {
    let mut acc: HashMap<u64, (f64, f64)> = HashMap::new();
    for (k, v) in newest {
        if !k.starts_with(&format!("{:?}\u{1}", fam)) {
            continue;
        }
        let (m, backend, _extra, _s, le) = split_key(k);
        if m != model {
            continue;
        }
        if only_backends.is_some_and(|allowed| !allowed.contains(&backend)) {
            continue;
        }
        let base = oldest.get(k).copied().unwrap_or(0.0);
        let delta = (v - base).max(0.0);
        let sort = le.to_bits();
        let e = acc.entry(sort).or_insert((le, 0.0));
        e.1 += delta;
    }
    let mut out: Vec<(f64, f64)> = acc.values().copied().collect();
    out.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    out
}

/// 某模型下单个后端的直方图桶差分（用于后端粒度的 TTFT P95）
fn pct_buckets_backend(
    oldest: &HashMap<String, f64>,
    newest: &HashMap<String, f64>,
    fam: Fam,
    model: &str,
    backend: &str,
) -> Vec<(f64, f64)> {
    let mut acc: HashMap<u64, (f64, f64)> = HashMap::new();
    for (k, v) in newest {
        if !k.starts_with(&format!("{:?}\u{1}", fam)) {
            continue;
        }
        let (m, be, _extra, _s, le) = split_key(k);
        if m != model || be != backend {
            continue;
        }
        let base = oldest.get(k).copied().unwrap_or(0.0);
        let delta = (v - base).max(0.0);
        let e = acc.entry(le.to_bits()).or_insert((le, 0.0));
        e.1 += delta;
    }
    let mut out: Vec<(f64, f64)> = acc.values().copied().collect();
    out.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    out
}

fn level_of(busy: f64) -> (&'static str, &'static str) {
    if busy >= 75.0 {
        ("over", "过载")
    } else if busy >= 50.0 {
        ("busy", "繁忙")
    } else if busy >= 25.0 {
        ("normal", "正常")
    } else {
        ("smooth", "流畅")
    }
}

#[derive(Default)]
struct Acc {
    req: f64,
    http_err: f64,
    int_err: f64,
    active: f64,
    cap: f64,
    tps: f64,
    tokens_out: f64,
}

fn acc_mut<'a>(per: &'a mut HashMap<String, Acc>, model: &str, backend: &str) -> &'a mut Acc {
    per.entry(format!("{model}\u{1}{backend}")).or_default()
}

fn build_snapshot(samples: &VecDeque<Sample>) -> serde_json::Value {
    let Some(newest) = samples.back() else {
        return serde_json::json!({"ready": false});
    };
    let now = newest.ts;
    let rate_old = samples
        .iter()
        .find(|s| s.ts >= now - RATE_WINDOW_MS)
        .unwrap_or(newest);
    let pct_old = samples.front().unwrap_or(newest);
    let dt = ((now - rate_old.ts) as f64 / 1000.0).max(1.0);

    // (model, backend) -> counters
    let mut per: HashMap<String, Acc> = HashMap::new();
    let mut models: Vec<String> = Vec::new();

    // 模型级健康度优先用 (model, backend)，缺失时回退到 backend-only。
    // 完全缺失健康指标（旧版本或采集竞态）时按健康处理，避免误伤。
    let mut pair_health: HashMap<String, bool> = HashMap::new();
    let mut backend_health: HashMap<String, bool> = HashMap::new();
    for (k, v) in &newest.values {
        if k.split('\u{1}').next() != Some("Health") {
            continue;
        }
        let (model, backend, _extra, _s, _le) = split_key(k);
        if model.is_empty() {
            backend_health.insert(backend, *v >= 0.5);
        } else {
            pair_health.insert(format!("{model}\u{1}{backend}"), *v >= 0.5);
        }
    }
    let backend_is_healthy = |model: &str, backend: &str| -> bool {
        pair_health
            .get(&format!("{model}\u{1}{backend}"))
            .copied()
            .or_else(|| backend_health.get(backend).copied())
            .unwrap_or(true)
    };

    for (k, v) in &newest.values {
        let (model, backend, extra, _s, _le) = split_key(k);
        if model.is_empty() || model == "-" || model == "unknown" {
            continue;
        }
        if !models.contains(&model) {
            models.push(model.clone());
        }
        let base = rate_old.values.get(k).copied().unwrap_or(0.0);
        let delta = (v - base).max(0.0);
        if k.starts_with("Requests") {
            let e = acc_mut(&mut per, &model, &backend);
            e.req += delta;
            if extra.starts_with('4') || extra.starts_with('5') {
                e.http_err += delta;
            }
        } else if k.starts_with("Errors") {
            if extra != "client_error" {
                acc_mut(&mut per, &model, &backend).int_err += delta;
            }
        } else if k.starts_with("Tokens") && extra == "completion" {
            acc_mut(&mut per, &model, &backend).tokens_out += delta;
        }
    }
    for (k, v) in &newest.values {
        let (model, backend, _e, _s, _le) = split_key(k);
        if k.starts_with("Active") {
            acc_mut(&mut per, &model, &backend).active = *v;
        } else if k.starts_with("Tps") {
            let e = acc_mut(&mut per, &model, &backend);
            if *v > e.tps {
                e.tps = *v;
            }
        }
    }
    for (k, v) in &newest.caps {
        let (model, backend, _e, _s, _le) = split_key(k);
        acc_mut(&mut per, &model, &backend).cap = *v;
    }

    // 按模型聚合
    let mut model_rows = Vec::new();
    for model in &models {
        let mut total_req = 0.0;
        let mut all_req = 0.0;
        let mut active = 0.0;
        let mut http_err = 0.0;
        let mut int_err = 0.0;
        let mut out_tok = 0.0;
        let mut max_tps: f64 = 0.0;
        let mut backends: Vec<serde_json::Value> = Vec::new();
        let mut shares: HashMap<String, f64> = HashMap::new();
        let mut healthy_backends: HashSet<String> = HashSet::new();
        for (k, acc) in &per {
            // per 的 key 是 "model\u{1}backend"（没有 family 前缀）
            let mut it = k.split('\u{1}');
            let m = it.next().unwrap_or("");
            let backend = it.next().unwrap_or("");
            if m != model || backend.is_empty() || backend == "-" || backend == "unknown" {
                continue;
            }
            all_req += acc.req;
            if backend_is_healthy(model, backend) {
                healthy_backends.insert(backend.to_string());
                total_req += acc.req;
                active += acc.active;
                http_err += acc.http_err;
                int_err += acc.int_err;
                out_tok += acc.tokens_out;
                max_tps = max_tps.max(acc.tps);
            }
            shares.insert(backend.to_string(), acc.req);
            backends.push(serde_json::json!({
                "name": backend,
                "req": acc.req.round(),
                "share": 0.0,
                "active": acc.active.round() as i64,
                "decode": (acc.tps * 10.0).round() / 10.0,
            }));
        }
        // 即使 60s 内没有流量也要保留：面板需要显示“空闲模型”而不是让它凭空消失
        if backends.is_empty() {
            continue;
        }
        for b in backends.iter_mut() {
            let name = b.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let share = if all_req > 0.0 {
                shares.get(name).copied().unwrap_or(0.0) / all_req
            } else {
                0.0
            };
            b["share"] = serde_json::json!((share * 1000.0).round() / 1000.0);
        }
        // 每个后端独立的繁忙度与颜色等级：与星云解耦，按自身用量/延迟/并发计算
        for b in backends.iter_mut() {
            let name = b
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let b_req = b.get("req").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let b_share = b.get("share").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let b_active = b.get("active").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let b_decode = b.get("decode").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let b_cap = per
                .get(&format!("{model}\u{1}{name}"))
                .map(|a| a.cap)
                .unwrap_or(0.0);
            let b_http_err = per
                .get(&format!("{model}\u{1}{name}"))
                .map(|a| a.http_err)
                .unwrap_or(0.0);
            let b_ttft = pct_buckets_backend(
                &pct_old.values,
                &newest.values,
                Fam::TtftBucket,
                model,
                &name,
            );
            let b_p95 = quantile(&b_ttft, 0.95);
            // 并发：以 1h 峰值为参考；无峰值记录时用 4 作为基准
            let cap_ref = if b_cap > 0.0 { b_cap } else { 4.0 };
            let b_load = (b_active / cap_ref).min(1.0);
            let b_ttft_score = b_p95
                .map(|t| ((1.0_f64 + t / 3.0).ln() / (1.0_f64 + 60.0 / 3.0).ln()).min(1.0))
                .unwrap_or(0.0);
            let b_speed = (1.0 - (b_decode / 120.0)).clamp(0.0, 1.0);
            // 流量维度：该后端在自己的模型内占多少
            let b_traffic = b_share.clamp(0.0, 1.0);
            let b_busy =
                100.0 * (0.35 * b_load + 0.25 * b_ttft_score + 0.20 * b_speed + 0.20 * b_traffic);
            let b_err_rate = if b_req > 0.0 { b_http_err / b_req } else { 0.0 };
            let (b_level, _b_cn) = level_of(b_busy);
            let b_status = if b_err_rate > 0.10 || b_busy >= 75.0 {
                "jam"
            } else if b_busy >= 50.0 {
                "warn"
            } else if b_active <= 0.0 && b_req <= 0.0 {
                "idle"
            } else {
                "ok"
            };
            b["busy"] = serde_json::json!((b_busy * 10.0).round() / 10.0);
            b["level"] = serde_json::json!(b_level);
            b["status"] = serde_json::json!(b_status);
            b["ttftP95"] = serde_json::json!(b_p95.map(|v| (v * 100.0).round() / 100.0));
            b["errRate"] = serde_json::json!((b_err_rate * 10000.0).round() / 10000.0);
        }

        backends.sort_by(|a, b| {
            let sa = a.get("share").and_then(|v| v.as_f64()).unwrap_or(0.0);
            let sb = b.get("share").and_then(|v| v.as_f64()).unwrap_or(0.0);
            sb.partial_cmp(&sa).unwrap_or(std::cmp::Ordering::Equal)
        });
        let ttft_b = pct_buckets(
            &pct_old.values,
            &newest.values,
            Fam::TtftBucket,
            model,
            Some(&healthy_backends),
        );
        let p50 = quantile(&ttft_b, 0.5);
        let p95 = quantile(&ttft_b, 0.95);
        let http_rate = if total_req > 0.0 {
            http_err / total_req
        } else {
            0.0
        };
        let err_rate = if total_req > 0.0 {
            (http_err + int_err) / total_req
        } else {
            0.0
        };
        let success = 1.0 - http_rate;

        let healthy_count = healthy_backends.len();
        let all_broken = healthy_count == 0;
        let nb = healthy_count.max(1) as f64;
        let cap_ref = (active).max(nb * 4.0).max(1.0);
        let load = (active / cap_ref).min(1.0);
        let ttft_score = p95
            .map(|t| ((1.0_f64 + t / 3.0).ln() / (1.0_f64 + 60.0 / 3.0).ln()).min(1.0))
            .unwrap_or(0.0);
        let speed = (1.0 - (max_tps / 120.0)).clamp(0.0, 1.0);
        let busy = 100.0 * (0.35 * load + 0.25 * ttft_score + 0.20 * speed + 0.20 * 0.0);
        let (busy, level, level_cn) = if all_broken {
            (100.0, "fault", "熔断")
        } else {
            let (level, level_cn) = level_of(busy);
            (busy, level, level_cn)
        };
        let reason = if all_broken {
            "全部后端熔断或探测中".to_string()
        } else if http_rate > 0.10 || err_rate > 0.10 {
            format!(
                "错误率 {:.1}%（用户可见 {:.1}%）",
                err_rate * 100.0,
                http_rate * 100.0
            )
        } else if load > 0.0 {
            format!(
                "并发压力 {:.0}% · TTFT {:.0}% · TPS效率 {:.0}%",
                load * 100.0,
                ttft_score * 100.0,
                speed * 100.0
            )
        } else {
            String::new()
        };
        let status = if all_broken || http_rate > 0.10 || err_rate > 0.10 || busy >= 75.0 {
            "jam"
        } else if busy >= 50.0 {
            "warn"
        } else {
            "ok"
        };

        model_rows.push(serde_json::json!({
            "id": model,
            "name": model,
            "family": "all",
            "rpm": (total_req * 60.0 / dt * 100.0).round() / 100.0,
            "active": active.round() as i64,
            "ttftP50": p50.map(|v| (v * 100.0).round() / 100.0),
            "ttftP95": p95.map(|v| (v * 100.0).round() / 100.0),
            "decode": (max_tps * 10.0).round() / 10.0,
            "outTok": out_tok.round() * 60.0 / dt,
            "successRate": if all_broken {
                0.0
            } else {
                (success * 10000.0).round() / 10000.0
            },
            "errRate": ((err_rate * 10000.0).round() / 10000.0),
            "status": status,
            "level": level,
            "levelCn": level_cn,
            "reason": reason,
            "busy": (busy * 10.0).round() / 10.0,
            "parts": {
                "traffic": 0.0,
                "load": (load * 1000.0).round() / 1000.0,
                "ttft": (ttft_score * 1000.0).round() / 1000.0,
                "speed": (speed * 1000.0).round() / 1000.0,
            },
            "backends": backends,
        }));
    }
    model_rows.sort_by(|a, b| {
        let ra = a.get("rpm").and_then(|v| v.as_f64()).unwrap_or(0.0);
        let rb = b.get("rpm").and_then(|v| v.as_f64()).unwrap_or(0.0);
        rb.partial_cmp(&ra).unwrap_or(std::cmp::Ordering::Equal)
    });

    let total_rpm: f64 = model_rows
        .iter()
        .map(|m| m.get("rpm").and_then(|v| v.as_f64()).unwrap_or(0.0))
        .sum();
    let total_active: i64 = model_rows
        .iter()
        .map(|m| m.get("active").and_then(|v| v.as_i64()).unwrap_or(0))
        .sum();
    let idle = model_rows
        .iter()
        .filter(|m| {
            m.get("level").and_then(|v| v.as_str()) == Some("smooth")
                && m.get("active").and_then(|v| v.as_i64()).unwrap_or(0) == 0
        })
        .count();

    serde_json::json!({
        "ready": true,
        "ts": now,
        "gateway": "",
        "instance": "",
        "window": 60,
        "pctWindow": 300,
        "totals": {
            "rpm": (total_rpm * 10.0).round() / 10.0,
            "active": total_active,
            "models": model_rows.len(),
            "idle": idle,
            "jam": model_rows.iter().filter(|m| m.get("status").and_then(|v| v.as_str()) == Some("jam")).count(),
            "ttftP50": serde_json::Value::Null,
            "ttftP95": serde_json::Value::Null,
            "decode": model_rows.iter().filter_map(|m| m.get("decode").and_then(|v| v.as_f64())).fold(0.0, f64::max),
            "outTok": model_rows.iter().filter_map(|m| m.get("outTok").and_then(|v| v.as_f64())).sum::<f64>().round(),
        },
        "models": model_rows,
        "starts": recent_starts(now - 60_000),
    })
}

static SNAPSHOT: Lazy<Mutex<serde_json::Value>> =
    Lazy::new(|| Mutex::new(serde_json::json!({"ready": false})));

/// 启动采样任务（在 tokio runtime 中调用一次）。
pub fn start_sampler() {
    tokio::spawn(async move {
        let mut samples: VecDeque<Sample> = VecDeque::new();
        loop {
            let ts = now_ms();
            NOW_MS.store(ts, Ordering::Relaxed);
            let (values, caps) = flatten();
            samples.push_back(Sample { ts, values, caps });
            while let Some(front) = samples.front() {
                if ts - front.ts > PCT_WINDOW_MS + 10_000 {
                    samples.pop_front();
                } else {
                    break;
                }
            }
            let snap = build_snapshot(&samples);
            if let Ok(mut guard) = SNAPSHOT.lock() {
                *guard = snap;
            }
            tokio::time::sleep(std::time::Duration::from_millis(SAMPLE_MS as u64)).await;
        }
    });
}

/// 读取当前快照（面板轮询）。
pub fn snapshot() -> serde_json::Value {
    LAST_READ.store(now_ms(), Ordering::Relaxed);
    SNAPSHOT
        .lock()
        .map(|g| g.clone())
        .unwrap_or_else(|_| serde_json::json!({"ready": false}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantile_interpolates_between_buckets() {
        let b = [(0.1, 10.0), (1.0, 20.0), (10.0, 40.0)];
        let p50 = quantile(&b, 0.5).unwrap();
        assert!(p50 >= 1.0 && p50 <= 10.0);
    }

    #[test]
    fn quantile_survives_zero_inf_bucket() {
        // 模拟 +Inf 桶取不到值（旧 bug）时，quantile 仍应基于其余桶给出结果
        let b = [
            (0.64, 72.0),
            (1.28, 3945.0),
            (2.56, 8000.0),
            (f64::INFINITY, 0.0),
        ];
        assert!(quantile(&b, 0.95).is_some());
        let p95 = quantile(&b, 0.95).unwrap();
        assert!(p95 > 0.0);
    }

    #[test]
    fn level_thresholds() {
        assert_eq!(level_of(10.0).0, "smooth");
        assert_eq!(level_of(30.0).0, "normal");
        assert_eq!(level_of(60.0).0, "busy");
        assert_eq!(level_of(90.0).0, "over");
    }

    #[test]
    fn inactive_emit_is_cheap_and_safe() {
        emit_start(
            "m",
            "b",
            StartTag::from_endpoint(Some("chat/completions"), 0),
        );
    }

    fn sample_at(ts: i64, entries: Vec<(String, f64)>) -> Sample {
        Sample {
            ts,
            values: entries.into_iter().collect(),
            caps: HashMap::new(),
        }
    }

    fn model_row<'a>(snap: &'a serde_json::Value, model: &str) -> &'a serde_json::Value {
        snap["models"]
            .as_array()
            .expect("models array")
            .iter()
            .find(|row| row["id"] == model)
            .expect("model row")
    }

    /// 熔断后端仍出现在 backends 明细里，但它的 TPS、TTFT、错误率与并发
    /// 都不能进入模型级的加权计算。
    #[test]
    fn model_aggregation_ignores_circuit_open_backends() {
        let model = "live-health-model";
        let healthy = "healthy-backend";
        let broken = "broken-backend";
        let newest = sample_at(
            60_000,
            vec![
                (key(Fam::Requests, model, healthy, "200", 0.0), 5.0),
                (key(Fam::Requests, model, broken, "200", 0.0), 10.0),
                (key(Fam::Requests, model, broken, "500", 0.0), 10.0),
                (key(Fam::Active, model, healthy, "", 0.0), 2.0),
                (key(Fam::Active, model, broken, "", 0.0), 9.0),
                (key(Fam::Tps, model, healthy, "", 0.0), 40.0),
                (key(Fam::Tps, model, broken, "", 0.0), 200.0),
                (key(Fam::Tokens, model, healthy, "completion", 0.0), 100.0),
                (key(Fam::Tokens, model, broken, "completion", 0.0), 1000.0),
                (key(Fam::TtftBucket, model, healthy, "", 1.0), 30.0),
                (key(Fam::TtftBucket, model, broken, "", 5.0), 1000.0),
                (key(Fam::Health, model, healthy, "", 0.0), 1.0),
                // 模型维度缺失时回退到 backend-only 健康视图。
                (key(Fam::Health, "", broken, "", 0.0), 0.0),
            ],
        );
        let samples = VecDeque::from([sample_at(0, Vec::new()), newest]);
        let snap = build_snapshot(&samples);
        let row = model_row(&snap, model);

        assert_eq!(row["decode"], 40.0, "熔断实例的旧 TPS 不应抬高模型 TPS");
        assert_eq!(row["active"], 2);
        assert!((row["rpm"].as_f64().unwrap() - 5.0).abs() < 0.01);
        assert_eq!(row["successRate"], 1.0, "熔断实例的错误不应拉低模型成功率");
        assert!((row["outTok"].as_f64().unwrap() - 100.0).abs() < 0.01);
        let p95 = row["ttftP95"].as_f64().expect("healthy ttft p95");
        assert!(p95 <= 1.01, "熔断实例的 TTFT 不应参与模型分位，got {p95}");
        assert_eq!(row["status"], "ok");

        let backends = row["backends"].as_array().unwrap();
        assert_eq!(backends.len(), 2);
        let broken_row = backends.iter().find(|b| b["name"] == broken).unwrap();
        assert_eq!(broken_row["req"], 20.0);
        assert_eq!(broken_row["decode"], 200.0);
    }

    /// 全部后端都熔断时不应伪装成空闲/健康模型。
    #[test]
    fn model_with_all_backends_open_is_reported_as_fault() {
        let model = "live-all-open-model";
        let backend = "only-backend";
        let newest = sample_at(
            60_000,
            vec![
                (key(Fam::Requests, model, backend, "500", 0.0), 3.0),
                (key(Fam::Active, model, backend, "", 0.0), 1.0),
                (key(Fam::Tps, model, backend, "", 0.0), 80.0),
                (key(Fam::Health, model, backend, "", 0.0), 0.0),
            ],
        );
        let samples = VecDeque::from([sample_at(0, Vec::new()), newest]);
        let snap = build_snapshot(&samples);
        let row = model_row(&snap, model);

        assert_eq!(row["status"], "jam");
        assert_eq!(row["level"], "fault");
        assert_eq!(row["busy"], 100.0);
        assert_eq!(row["decode"], 0.0);
        assert_eq!(row["active"], 0);
        assert_eq!(row["successRate"], 0.0);
        assert_eq!(row["reason"], "全部后端熔断或探测中");
        assert_eq!(row["backends"].as_array().unwrap().len(), 1);
    }
}
