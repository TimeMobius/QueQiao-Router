use crate::app_error::AppError;
use crate::client::cache_weave;
use crate::config::types::ClientConfig;
use crate::db::records::log_non_streaming_request;
use crate::handlers::log_utils::{log_stream_interruption, truncate_json};
use crate::metrics::middleware::get_metrics_sender;
use crate::metrics::prometheus::{TTFT, TTFT_10M_MAX, TTFT_1H_MAX, TTFT_1M_MAX};
use crate::metrics::sliding_window;
use crate::metrics::tps::DecodeWindow;
use crate::metrics::worker::MetricEvent;
use crate::models::requests::RequestPayload;
use crate::models::AccessLogMeta;
use crate::state::app_state::AppState;
use axum::{
    http::HeaderMap,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    Json,
};
use bytes::Bytes;
use eventsource_stream::{Event as UpstreamEvent, Eventsource};
use futures::stream::{self, Stream, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error, Level};

/// Sentinel pushed into the logger channel when an upstream SSE error
/// terminates the stream, so the logger task can mark the request failed
/// in the success-rate metrics. Cannot collide with a valid SSE JSON chunk.
const STREAM_UPSTREAM_ERROR_SENTINEL: &str = "\u{0}__STREAM_UPSTREAM_ERROR__\u{0}";
const DEBUG_RAW_BODY_TAIL_LIMIT: usize = 16 * 1024;
type RawBodyTail = Arc<Mutex<Vec<u8>>>;

/// 送往流式日志任务的 chunk，附带**上游事件到达时**的时间戳。
///
/// decode 计时依赖首 token 与末 token 两个时间点，若在日志任务里用
/// `Instant::now()` 取时间，会把日志任务自身的排队/解析延迟算进去；
/// 在生产者侧打时间戳可以避免这部分失真。
#[derive(Debug)]
pub struct TimedChunk {
    pub data: String,
    pub received_at: Instant,
}

impl TimedChunk {
    pub fn new(data: String) -> Self {
        Self {
            data,
            received_at: Instant::now(),
        }
    }
}

/// Default maximum silence *between* upstream SSE chunks.
///
/// This budget deliberately starts only after the first body byte: a slow
/// model that needs a long prefill before its first token is TTFT, not a
/// stalled stream, and must not be killed by the idle guard. Once bytes have
/// started flowing, 300s of silence is far above any normal inter-token gap
/// while still turning a dead stream into a visible error chunk instead of
/// waiting for the 30-minute global HTTP timeout.
pub const DEFAULT_STREAM_IDLE_TIMEOUT_SEC: u64 = 300;

/// Default maximum wait for the *first* upstream SSE byte.
///
/// `0` (disabled) preserves the pre-existing behavior: the 60s response-header
/// timeout in `client/proxy.rs` plus the 1800s global HTTP timeout decide when
/// to give up. Enable it only when a hard cap on time-to-first-token is
/// desired.
pub const DEFAULT_STREAM_FIRST_BYTE_TIMEOUT_SEC: u64 = 0;

fn env_timeout(name: &str, default_secs: u64) -> Option<Duration> {
    let seconds = std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default_secs);
    (seconds > 0).then(|| Duration::from_secs(seconds))
}

/// Mid-stream idle budget from `STREAM_IDLE_TIMEOUT_SEC`; `0` disables it.
fn stream_idle_timeout() -> Option<Duration> {
    env_timeout("STREAM_IDLE_TIMEOUT_SEC", DEFAULT_STREAM_IDLE_TIMEOUT_SEC)
}

/// First-byte budget from `STREAM_FIRST_BYTE_TIMEOUT_SEC`; `0` disables it.
fn stream_first_byte_timeout() -> Option<Duration> {
    env_timeout(
        "STREAM_FIRST_BYTE_TIMEOUT_SEC",
        DEFAULT_STREAM_FIRST_BYTE_TIMEOUT_SEC,
    )
}

/// Boxed upstream byte stream with the SSE stall guard applied.
type UpstreamByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>;

/// Guards the upstream SSE body without capping time-to-first-token.
///
/// Two independent budgets:
/// - `first_byte`: max wait before the first body byte. `None` (the default)
///   leaves slow first tokens to the existing header/global timeouts.
/// - `idle`: max gap between body bytes once the stream has started.
struct IdleGuardedStream<S> {
    inner: Pin<Box<S>>,
    idle: Option<Duration>,
    first_byte: Option<Duration>,
    seen_first_byte: bool,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<S> IdleGuardedStream<S> {
    fn new(inner: S, idle: Option<Duration>, first_byte: Option<Duration>) -> Self {
        let mut guarded = Self {
            inner: Box::pin(inner),
            idle,
            first_byte,
            seen_first_byte: false,
            timer: None,
        };
        guarded.arm();
        guarded
    }

    /// (Re)arm the timer for the phase the stream is currently in.
    fn arm(&mut self) {
        let budget = if self.seen_first_byte {
            self.idle
        } else {
            self.first_byte
        };
        self.timer = budget.map(|budget| Box::pin(tokio::time::sleep(budget)));
    }

    fn timeout_error(&self) -> std::io::Error {
        let (budget, phase) = if self.seen_first_byte {
            (self.idle, "between upstream SSE chunks")
        } else {
            (self.first_byte, "before the first upstream SSE byte")
        };
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!(
                "upstream sent no SSE data for {:?} {phase}",
                budget.unwrap_or_default()
            ),
        )
    }
}

impl<S> Stream for IdleGuardedStream<S>
where
    S: Stream<Item = Result<Bytes, reqwest::Error>>,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        // Poll the body first: buffered bytes must win over an expired timer.
        // The timer may have aged while a slow client was not reading the
        // response, which is not an upstream stall.
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                this.seen_first_byte = true;
                this.arm();
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                error,
            )))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => {
                if let Some(timer) = this.timer.as_mut() {
                    if timer.as_mut().poll(cx).is_ready() {
                        let error = this.timeout_error();
                        this.timer = None;
                        return Poll::Ready(Some(Err(error)));
                    }
                }
                Poll::Pending
            }
        }
    }
}

/// `eventsource-stream` and the SSE handler already know how to surface a
/// stream error as an `upstream stream interrupted` chunk and an audit row;
/// this adapter only supplies the deadlines.
fn idle_guarded_body_stream<S>(
    stream: S,
    idle: Option<Duration>,
    first_byte: Option<Duration>,
) -> UpstreamByteStream
where
    S: Stream<Item = Result<Bytes, reqwest::Error>> + Send + 'static,
{
    Box::pin(IdleGuardedStream::new(stream, idle, first_byte))
}

/// 流式请求的最终结局。上游读取由下游驱动：客户端断开时整条上游流被 drop，
/// 既无 `None` 也无 `Err`，结局停在 `RUNNING`，由 logger 判定为客户端中断。
pub const STREAM_OUTCOME_RUNNING: u8 = 0;
pub const STREAM_OUTCOME_COMPLETED: u8 = 1;
pub const STREAM_OUTCOME_UPSTREAM_ERROR: u8 = 2;

/// 跨任务共享的流结局标记：首个终态优先。
#[derive(Clone, Default)]
pub struct StreamOutcome(Arc<AtomicU8>);

impl StreamOutcome {
    pub fn new() -> Self {
        Self(Arc::new(AtomicU8::new(STREAM_OUTCOME_RUNNING)))
    }

    pub fn mark(&self, outcome: u8) {
        let _ = self.0.compare_exchange(
            STREAM_OUTCOME_RUNNING,
            outcome,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    pub fn get(&self) -> u8 {
        self.0.load(Ordering::Acquire)
    }
}

/// `Err` → 上游中断，`None` → 正常结束；被 drop（客户端断开）则不落任何结局。
pub struct OutcomeSignal<S> {
    inner: Pin<Box<S>>,
    outcome: StreamOutcome,
}

impl<S> OutcomeSignal<S> {
    pub fn new(inner: S, outcome: StreamOutcome) -> Self {
        Self {
            inner: Box::pin(inner),
            outcome,
        }
    }
}

impl<S, T, E> Stream for OutcomeSignal<S>
where
    S: Stream<Item = Result<T, E>>,
{
    type Item = Result<T, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Err(error))) => {
                this.outcome.mark(STREAM_OUTCOME_UPSTREAM_ERROR);
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                this.outcome.mark(STREAM_OUTCOME_COMPLETED);
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

/// 结局 → 审计状态码：`200` 正常 / `499` 客户端提前断开 / `502` 上游 SSE 中断。
pub fn outcome_to_status(outcome: u8, saw_terminal_event: bool) -> (i64, Option<String>) {
    if outcome == STREAM_OUTCOME_UPSTREAM_ERROR {
        (502, Some("upstream stream interrupted".to_string()))
    } else if outcome == STREAM_OUTCOME_COMPLETED || saw_terminal_event {
        (200, None)
    } else {
        (
            499,
            Some("client disconnected before stream completed".to_string()),
        )
    }
}

struct ToolCallAccumulator {
    index: u64,
    id: Option<String>,
    r#type: Option<String>,
    name: Option<String>,
    arguments: String,
}

struct StreamAccumulator {
    content: String,
    reasoning: String,
    reasoning_content: String,
    role: String,
    tool_calls: HashMap<u64, ToolCallAccumulator>,
}

/// delta 是否携带真实输出 token。
///
/// role、空 content、空 arguments 等协议/占位块不算 token，否则会把
/// decode 窗口的起点提前到“预填充完成但还没出字”的时刻。
fn chat_delta_has_output_tokens(delta: &Value) -> bool {
    ["content", "reasoning", "reasoning_content", "refusal"]
        .iter()
        .any(|key| {
            delta
                .get(*key)
                .and_then(|v| v.as_str())
                .is_some_and(|text| !text.is_empty())
        })
        || delta
            .get("tool_calls")
            .and_then(|v| v.as_array())
            .is_some_and(|tool_calls| {
                tool_calls.iter().any(|tool_call| {
                    tool_call.get("function").is_some_and(|func| {
                        ["name", "arguments"].iter().any(|key| {
                            func.get(*key)
                                .and_then(|v| v.as_str())
                                .is_some_and(|text| !text.is_empty())
                        })
                    })
                })
            })
}

impl StreamAccumulator {
    fn new() -> Self {
        Self {
            content: String::new(),
            reasoning: String::new(),
            reasoning_content: String::new(),
            role: "assistant".to_string(),
            tool_calls: HashMap::new(),
        }
    }

    fn update(&mut self, delta: &Value) {
        if let Some(r) = delta.get("role").and_then(|s| s.as_str()) {
            self.role = r.to_string();
        }
        if let Some(c) = delta.get("content").and_then(|s| s.as_str()) {
            self.content.push_str(c);
        }
        if let Some(r) = delta.get("reasoning").and_then(|s| s.as_str()) {
            self.reasoning.push_str(r);
        }
        if let Some(rc) = delta.get("reasoning_content").and_then(|s| s.as_str()) {
            self.reasoning_content.push_str(rc);
        }
        if let Some(tcs) = delta.get("tool_calls").and_then(|v| v.as_array()) {
            for tc in tcs {
                if let Some(index) = tc.get("index").and_then(|i| i.as_u64()) {
                    let acc = self.tool_calls.entry(index).or_insert(ToolCallAccumulator {
                        index,
                        id: None,
                        r#type: None,
                        name: None,
                        arguments: String::new(),
                    });
                    if let Some(id) = tc.get("id").and_then(|s| s.as_str()) {
                        acc.id = Some(id.to_string());
                    }
                    if let Some(t) = tc.get("type").and_then(|s| s.as_str()) {
                        acc.r#type = Some(t.to_string());
                    }
                    if let Some(func) = tc.get("function") {
                        if let Some(name) = func.get("name").and_then(|s| s.as_str()) {
                            acc.name = Some(name.to_string());
                        }
                        if let Some(args) = func.get("arguments").and_then(|s| s.as_str()) {
                            acc.arguments.push_str(args);
                        }
                    }
                }
            }
        }
    }

    fn to_message_json(&self) -> Value {
        let mut msg = json!({ "role": self.role });
        if !self.content.is_empty() {
            msg["content"] = json!(self.content);
        }
        if !self.reasoning.is_empty() {
            msg["reasoning"] = json!(self.reasoning);
        }
        if !self.reasoning_content.is_empty() {
            msg["reasoning_content"] = json!(self.reasoning_content);
        }
        if !self.tool_calls.is_empty() {
            let mut tcs: Vec<_> = self.tool_calls.values().collect();
            tcs.sort_by_key(|tc| tc.index);
            let tool_calls_json: Vec<Value> = tcs
                .iter()
                .map(|tc| {
                    json!({
                        "id": tc.id,
                        "type": tc.r#type.clone().unwrap_or_else(|| "function".to_string()),
                        "function": { "name": tc.name, "arguments": tc.arguments }
                    })
                })
                .collect();
            msg["tool_calls"] = json!(tool_calls_json);
        }
        msg
    }
}

async fn stream_logger_task(
    mut rx: mpsc::UnboundedReceiver<TimedChunk>,
    app_state: Arc<AppState>,
    headers: HeaderMap,
    payload: RequestPayload,
    request_body: Value,
    client_ip: String,
    is_chat: bool,
    model: String,
    backend: String,
    start_time: Instant,
    endpoint: String,
    status: String,
    outcome: StreamOutcome,
) {
    let mut accumulator = StreamAccumulator::new();
    let mut last_chunk: Option<Value> = None;
    let mut first_chunk: Option<Value> = None;
    let mut captured_usage: Option<Value> = None;
    let mut captured_finish_reason: Option<String> = None;
    let mut _ttft_recorded = false;
    let mut ttft_secs: Option<f64> = None;
    let mut decode_window = DecodeWindow::default();
    let mut stream_failed = false;

    while let Some(TimedChunk {
        data: chunk_str,
        received_at,
    }) = rx.recv().await
    {
        // The upstream SSE stream terminated with an error; record the request
        // as unsuccessful but do not treat the sentinel as stream content.
        if chunk_str == STREAM_UPSTREAM_ERROR_SENTINEL {
            stream_failed = true;
            continue;
        }

        // Deserialize in background task
        let chunk: Value = match serde_json::from_str(&chunk_str) {
            Ok(v) => v,
            Err(e) => {
                error!("Failed to deserialize chunk in logger task: {}", e);
                continue;
            }
        };

        if first_chunk.is_none() {
            first_chunk = Some(chunk.clone());
            // Record TTFT on first chunk with any delta (not just non-empty content)
            if let Some(choices) = chunk.get("choices").and_then(|c| c.as_array()) {
                if let Some(choice) = choices.first() {
                    // Record TTFT on first delta - whether content is empty or not
                    if is_chat && choice.get("delta").is_some() {
                        let ttft = start_time.elapsed().as_secs_f64();
                        ttft_secs = Some(ttft);
                        TTFT.with_label_values(&[&model, &backend]).observe(ttft);
                        sliding_window::update_ttft_windows(ttft, &model, &backend);
                        TTFT_1M_MAX
                            .with_label_values(&[&model, &backend])
                            .set(sliding_window::get_ttft_1m_max(&model, &backend));
                        TTFT_10M_MAX
                            .with_label_values(&[&model, &backend])
                            .set(sliding_window::get_ttft_10m_max(&model, &backend));
                        TTFT_1H_MAX
                            .with_label_values(&[&model, &backend])
                            .set(sliding_window::get_ttft_1h_max(&model, &backend));
                        _ttft_recorded = true;
                    } else if !is_chat && choice.get("text").is_some() {
                        let ttft = start_time.elapsed().as_secs_f64();
                        ttft_secs = Some(ttft);
                        TTFT.with_label_values(&[&model, &backend]).observe(ttft);
                        sliding_window::update_ttft_windows(ttft, &model, &backend);
                        TTFT_1M_MAX
                            .with_label_values(&[&model, &backend])
                            .set(sliding_window::get_ttft_1m_max(&model, &backend));
                        TTFT_10M_MAX
                            .with_label_values(&[&model, &backend])
                            .set(sliding_window::get_ttft_10m_max(&model, &backend));
                        TTFT_1H_MAX
                            .with_label_values(&[&model, &backend])
                            .set(sliding_window::get_ttft_1h_max(&model, &backend));
                        _ttft_recorded = true;
                    }
                }
            }
        }
        last_chunk = Some(chunk.clone());

        // Capture Usage (often in the last chunk).
        // TPS / token 计数统一由 metrics worker 处理，避免流式路径与
        // MetricEvent 重复记账（chat 流式此前会同时在这里和 worker 各记一次）。
        if let Some(u) = chunk.get("usage") {
            captured_usage = Some(u.clone());
        }

        if let Some(choices) = chunk.get("choices").and_then(|c| c.as_array()) {
            if let Some(choice) = choices.first() {
                // Capture Finish Reason
                if let Some(fr) = choice.get("finish_reason").and_then(|s| s.as_str()) {
                    captured_finish_reason = Some(fr.to_string());
                }

                let has_output_tokens = if is_chat {
                    choice
                        .get("delta")
                        .is_some_and(chat_delta_has_output_tokens)
                } else {
                    choice
                        .get("text")
                        .and_then(|s| s.as_str())
                        .is_some_and(|text| !text.is_empty())
                };
                if has_output_tokens {
                    decode_window.observe(received_at);
                }

                if is_chat {
                    if let Some(delta) = choice.get("delta") {
                        accumulator.update(delta);
                    }
                } else if let Some(text) = choice.get("text").and_then(|s| s.as_str()) {
                    accumulator.content.push_str(text);
                }
            }
        }
    }

    let upstream_error = outcome.get() == STREAM_OUTCOME_UPSTREAM_ERROR;
    // v6.5：流式请求在最终 usage 到达后回写一次缓存校准；失败流不污染索引。
    if !upstream_error {
        if cache_weave::is_active() {
            if let Some(ref usage) = captured_usage {
                cache_weave::observe_usage(
                    &model,
                    &backend,
                    payload.get_routing_keys().as_deref(),
                    usage,
                );
            }
        }
    }
    if last_chunk.is_some() || upstream_error {
        let (db_status, db_error) = outcome_to_status(outcome.get(), false);
        let mut final_chunk = last_chunk.unwrap_or_else(|| {
            json!({
                "object": "chat.completion",
                "choices": [{ "index": 0 }],
                "usage": null
            })
        });

        // If it's empty (e.g. only one chunk), fallback to first_chunk or mock
        if final_chunk.get("choices").is_none() {
            if let Some(first) = first_chunk {
                final_chunk = first;
            }
        }

        // Ensure 'choices' exists AND is not empty
        let choices_valid = final_chunk
            .get("choices")
            .and_then(|c| c.as_array())
            .map(|arr| !arr.is_empty())
            .unwrap_or(false);

        if !choices_valid {
            final_chunk["choices"] = json!([{ "index": 0 }]);
        }

        // Inject accumulated content
        if is_chat {
            final_chunk["choices"][0]["message"] = accumulator.to_message_json();
            if let Some(choice) = final_chunk["choices"][0].as_object_mut() {
                choice.remove("delta");
            }
        } else {
            final_chunk["choices"][0]["text"] = json!(accumulator.content);
        }

        // Inject captured Usage and Finish Reason
        if let Some(ref u) = captured_usage {
            final_chunk["usage"] = u.clone();
        }
        if let Some(fr) = captured_finish_reason {
            if let Some(choice) = final_chunk["choices"][0].as_object_mut() {
                choice.insert("finish_reason".to_string(), json!(fr));
            }
        }

        let log_latency_ms = start_time.elapsed().as_secs_f64() * 1000.0;
        log_non_streaming_request(
            &app_state,
            &headers,
            &payload,
            &request_body,
            &final_chunk,
            client_ip,
            crate::db::records::LogMeta {
                latency_ms: Some(log_latency_ms),
                ttft_ms: ttft_secs.map(|s| s * 1000.0),
                status: Some(db_status),
                backend: Some(backend.clone()),
                endpoint: Some(endpoint.clone()),
                error: db_error,
                ..Default::default()
            },
        )
        .await;

        // 发送完整流式延迟指标
        let total_elapsed = start_time.elapsed().as_secs_f64();

        // decode 窗口只覆盖首 token → 末 token，不计排队/prefill。
        let tps_secs = decode_window.secs();

        // 提取 usage 信息
        let (completion_tokens, prompt_tokens) = captured_usage
            .as_ref()
            .map(|u| {
                let comp = u.get("completion_tokens").and_then(|v| v.as_u64());
                let prompt = u.get("prompt_tokens").and_then(|v| v.as_u64());
                (comp, prompt)
            })
            .unwrap_or((None, None));

        // 发送指标事件到 worker
        if let Some(sender) = get_metrics_sender() {
            let event = MetricEvent {
                endpoint,
                status,
                model: model.clone(),
                backend: backend.clone(),
                latency: total_elapsed,
                is_success: !stream_failed,
                completion_tokens,
                prompt_tokens,
                tps_secs,
            };
            let _ = sender.try_send(event);
        }
    }
}

/// 无分配预扫描，识别 `"choices":[]`（容错冒号/括号后空白）。
/// 让快速通道对正常 chunk 保持零拷贝，仅在命中时才付出解析成本。
fn has_empty_choices_marker(data: &str) -> bool {
    const KEY: &str = "\"choices\"";
    let mut search = data;
    while let Some(pos) = search.find(KEY) {
        let after = search[pos + KEY.len()..].trim_start();
        if let Some(after) = after.strip_prefix(':') {
            let after = after.trim_start();
            if let Some(after) = after.strip_prefix('[') {
                if after.trim_start().starts_with(']') {
                    return true;
                }
            }
        }
        search = &search[pos + KEY.len()..];
    }
    false
}

/// 廉价预扫描：chunk 是否带 `"model"` 字段。
///
/// 只在 `model_echo: inbound` 时用于决定是否值得付出一次 JSON 解析。
/// 纯子串匹配、零分配；`model` 通常只在首个 chunk 出现，因此热路径几乎无成本。
fn has_model_field_marker(data: &str) -> bool {
    data.contains("\"model\"")
}

/// 把 SSE chunk 里的 `model` 字段改写入站名（仅 `model_echo: inbound`）。
fn rewrite_chunk_model(value: &mut Value, inbound_model: &str) {
    if let Some(obj) = value.as_object_mut() {
        if obj.contains_key("model") {
            obj.insert("model".to_string(), json!(inbound_model));
        }
    }
}

/// 为 vLLM 结尾的 `"choices":[]` usage chunk 注入占位 choice，
/// 使严格解析 `choices[0]` 的下游（如 OpenWebUI）不越界崩溃，且不丢 usage。
/// 仅改动"存在但为空"的数组；缺失或非空时不动。返回是否注入。
fn ensure_non_empty_choices(value: &mut Value, is_chat: bool) -> bool {
    let is_empty_array = value
        .get("choices")
        .and_then(|c| c.as_array())
        .map(|arr| arr.is_empty())
        .unwrap_or(false);
    if !is_empty_array {
        return false;
    }
    let placeholder = if is_chat {
        json!({ "index": 0, "delta": {}, "finish_reason": null })
    } else {
        json!({ "index": 0, "text": "", "finish_reason": null })
    };
    value["choices"] = json!([placeholder]);
    true
}

enum UpstreamBodyStream<S> {
    Passthrough(S),
    Capturing { inner: S, tail: Arc<Mutex<Vec<u8>>> },
}

fn make_upstream_body_stream<S>(
    stream: S,
    capture_enabled: bool,
) -> (UpstreamBodyStream<S>, Option<RawBodyTail>) {
    if capture_enabled {
        let tail = Arc::new(Mutex::new(Vec::with_capacity(DEBUG_RAW_BODY_TAIL_LIMIT)));
        (
            UpstreamBodyStream::Capturing {
                inner: stream,
                tail: tail.clone(),
            },
            Some(tail),
        )
    } else {
        (UpstreamBodyStream::Passthrough(stream), None)
    }
}

fn append_debug_raw_body_tail(tail: &mut Vec<u8>, bytes: &[u8]) {
    if bytes.len() >= DEBUG_RAW_BODY_TAIL_LIMIT {
        tail.clear();
        tail.extend_from_slice(&bytes[bytes.len() - DEBUG_RAW_BODY_TAIL_LIMIT..]);
        return;
    }

    let overflow = (tail.len() + bytes.len()).saturating_sub(DEBUG_RAW_BODY_TAIL_LIMIT);
    if overflow > 0 {
        tail.drain(..overflow);
    }
    tail.extend_from_slice(bytes);
}

impl<S, E> Stream for UpstreamBodyStream<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
{
    type Item = Result<Bytes, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.as_mut().get_mut() {
            Self::Passthrough(inner) => Pin::new(inner).poll_next(cx),
            Self::Capturing { inner, tail } => match Pin::new(inner).poll_next(cx) {
                Poll::Ready(Some(Ok(bytes))) => {
                    match tail.lock() {
                        Ok(mut guard) => append_debug_raw_body_tail(&mut guard, &bytes),
                        Err(poisoned) => {
                            append_debug_raw_body_tail(&mut poisoned.into_inner(), &bytes);
                        }
                    }
                    Poll::Ready(Some(Ok(bytes)))
                }
                other => other,
            },
        }
    }
}

/// 在 SSE 流自然结束时补发 `[DONE]` 哨兵，防止客户端永远收不到流结束标记。
///
/// 背景：`eventsource-stream` 在以下两种情况下会**静默**丢弃最后一个不完整的 SSE 事件，
/// 不会发 Err 也不会发 events：
/// 1. 上游发送 `data: ...\n`（单换行）后关闭连接（缺少结尾的 `\n\n` 分隔符）。
/// 2. 上游 TCP 连接在写出最后一个 chunk 后被对端关闭，但 buffer 中仍有未解析的残余字节。
///
/// 这两种情况下 `eventsource-stream` 直接返回 `Poll::Ready(None)`，
/// `process_streaming_response` 的 flat_map 不会收到任何新的项，因此也不会
/// 触发现有的 `[DONE]` 发射路径 —— 客户端只能通过流量结束判断关闭，但 OpenAI 兼容
/// 客户端（如 OpenAI Python SDK）会因此在 `for chunk in stream` 处永久阻塞。
///
/// 行为约定：
/// - 上游已显式发送过 `[DONE]` → 直接结束（避免重复）
/// - 上游触发了错误解析路径（Err 分支已发 error chunk）→ 直接结束（保留原"错误不再发 [DONE]"语义）
/// - 上游流自然结束但未发 `[DONE]` → 补发一个
struct DoneSentinel {
    flag: Arc<AtomicBool>,
    emitted: bool,
}

impl Stream for DoneSentinel {
    type Item = Result<Event, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.emitted {
            return Poll::Ready(None);
        }
        self.emitted = true;
        if self.flag.load(Ordering::Relaxed) {
            // 上游已发 [DONE]（Ok 分支）或已发 error chunk（Err 分支），无需补发
            Poll::Ready(None)
        } else {
            // 兜底：流自然结束但未发 [DONE]，补发以让客户端能正常退出
            Poll::Ready(Some(Ok(Event::default().data("[DONE]"))))
        }
    }
}

/// Forwards an upstream stream until its first error, then becomes terminal.
///
/// The upstream body must not be polled again after a transport/decode error:
/// some body implementations keep returning the same error, which otherwise
/// turns one failed request into a tight log and SSE error loop.
struct TerminateOnError<S> {
    inner: Pin<Box<S>>,
    terminated: bool,
}

impl<S> TerminateOnError<S> {
    fn new(inner: S) -> Self {
        Self {
            inner: Box::pin(inner),
            terminated: false,
        }
    }
}

impl<S, T, E> Stream for TerminateOnError<S>
where
    S: Stream<Item = Result<T, E>>,
{
    type Item = Result<T, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.terminated {
            return Poll::Ready(None);
        }

        let next = self.inner.as_mut().poll_next(cx);
        match next {
            Poll::Ready(Some(Err(error))) => {
                self.terminated = true;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                self.terminated = true;
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

pub async fn process_streaming_response(
    app_state: Arc<AppState>,
    headers: HeaderMap,
    payload: RequestPayload,
    client_ip: String,
    response: reqwest::Response,
    client_config: &ClientConfig,
    is_chat: bool,
    request_body: &Value,
) -> Result<Response, AppError> {
    // 如果状态码不成功，直接作为普通 JSON 返回，不要包装成 SSE
    if !response.status().is_success() {
        let status = response.status();
        let body_bytes = response.bytes().await?;

        // 使用 simd-json 解析错误响应
        let mut buf = body_bytes.to_vec();
        let body_json: Value = simd_json::from_slice(&mut buf).unwrap_or_else(|_| {
            json!({
                "error": String::from_utf8_lossy(&body_bytes).to_string(),
                "error_type": "upstream_error"
            })
        });

        let error_msg = extract_error_msg(&body_json);

        let mut resp = (status, Json(body_json)).into_response();

        if let Some(msg) = error_msg {
            let log_body = serde_json::to_string(&truncate_json(request_body)).unwrap_or_default();
            resp.extensions_mut().insert(AccessLogMeta {
                model: payload.get_model().to_string(),
                backend: client_config.name.clone(),
                error: Some(msg),
                request_body: Some(log_body),
            });
        }

        return Ok(resp);
    }
    let (stream, raw_body_tail) = make_upstream_body_stream(
        idle_guarded_body_stream(
            response.bytes_stream(),
            stream_idle_timeout(),
            stream_first_byte_timeout(),
        ),
        tracing::enabled!(Level::DEBUG),
    );
    let special_prefix = client_config.special_prefix.clone().unwrap_or_default();
    let mut prefix_applied = false;

    // Resolve thinking format once for the streaming path
    let thinking_target = if is_chat {
        let config = app_state.config_manager.get_config_guard().await;
        config.resolve_thinking_format(client_config)
    } else {
        crate::config::types::ThinkingFormat::Passthrough
    };

    // Setup logger channel (String instead of Value)
    let (tx, rx) = mpsc::unbounded_channel::<TimedChunk>();
    let app_state_clone = app_state.clone();
    let headers_clone = headers.clone();
    let payload_clone = payload.clone();
    let request_body_clone = request_body.clone();
    let client_ip_clone = client_ip.clone();

    // Extract model from payload
    let model_name = match &payload {
        RequestPayload::Chat(c) => c.model.clone(),
        RequestPayload::Completion(c) => c.model.clone(),
        RequestPayload::Embedding(e) => e.model.clone(),
        RequestPayload::Rerank(_) => "rerank".to_string(),
        RequestPayload::Score(_) => "score".to_string(),
        RequestPayload::Classify(_) => "classify".to_string(),
        RequestPayload::SystemOne(c) => c.model.clone(),
        RequestPayload::Responses(c) => c.model.clone(),
        RequestPayload::AnthropicMessages(c) => c.model.clone(),
    };
    let backend = client_config.name.clone();

    // Clone for AccessLogMeta (before they're moved into async block)
    let model_for_meta = model_name.clone();
    let backend_for_meta = backend.clone();
    let stream_start_time = Instant::now();
    let outcome = StreamOutcome::new();
    let outcome_for_logger = outcome.clone();

    tokio::spawn(async move {
        stream_logger_task(
            rx,
            app_state_clone,
            headers_clone,
            payload_clone,
            request_body_clone,
            client_ip_clone,
            is_chat,
            model_name,
            backend,
            stream_start_time,
            (if is_chat {
                "/v1/chat/completions"
            } else {
                "/v1/completions"
            })
            .to_string(),
            "200".to_string(),
            outcome_for_logger,
        )
        .await;
    });

    let content_json_pointer = if is_chat {
        "/choices/0/delta/content"
    } else {
        "/choices/0/text"
    };

    let mut thinking_transformer =
        crate::handlers::thinking_transformer::ThinkingStreamTransformer::new(thinking_target);
    let apply_thinking = is_chat
        && !matches!(
            thinking_target,
            crate::config::types::ThinkingFormat::Passthrough
        );

    // Fast path: when no thinking transform and no special prefix,
    // skip the simd-json parse→transform→reserialize round-trip entirely.
    let needs_json_roundtrip = apply_thinking || !special_prefix.is_empty();

    // 可选的 model 回显改写（默认关闭）。
    // 这里**不**把它并入 needs_json_roundtrip：那会让每个 chunk 都付出
    // simd-json 解析+重序列化成本。改为先做廉价的子串预扫描，
    // 只有 chunk 里真的出现 `"model"` 才解析——而 model 通常只在首个
    // chunk 出现一次，热路径几乎零额外成本。
    let echo_inbound_model = client_config.model_echo == crate::config::types::ModelEcho::Inbound;
    let inbound_model_name = model_for_meta.clone();
    let model_for_error = model_for_meta.clone();
    let backend_for_error = backend_for_meta.clone();
    let raw_body_tail_for_error = raw_body_tail.clone();

    // 共享标志：上游/错误路径需要通知尾巴处的 DoneSentinel 是否已经走过 [DONE]
    // 或 error chunk 发射路径，避免兜底时重复发送或破坏"错误不再发 [DONE]"语义。
    let done_flag = Arc::new(AtomicBool::new(false));
    let done_flag_in_flat_map = done_flag.clone();

    // 使用 eventsource-stream 进行鲁棒的 SSE 解析
    let outcome_for_completion = outcome.clone();
    let upstream_stream = OutcomeSignal::new(TerminateOnError::new(stream.eventsource()), outcome);
    let sse_stream = upstream_stream.flat_map(move |result| {
        match result {
            Ok(event) => {
                if event.data == "[DONE]" {
                    // 上游显式发送 [DONE]：通知尾巴不再补发
                    done_flag_in_flat_map.store(true, Ordering::Relaxed);
                    outcome_for_completion.mark(STREAM_OUTCOME_COMPLETED);
                    if apply_thinking {
                        if let Some(flush_delta) = thinking_transformer.finalize() {
                            let flush_chunk =
                                json!({"choices": [{"index": 0, "delta": flush_delta}]});
                            if let Ok(flush_str) = simd_json::to_string(&flush_chunk) {
                                let _ = tx.send(TimedChunk::new(flush_str.clone()));
                                let flush_event = Event::default().data(flush_str);
                                return stream::iter(vec![
                                    Ok::<_, std::io::Error>(flush_event),
                                    Ok(Event::default().data("[DONE]")),
                                ]);
                            }
                        }
                    }
                    return stream::iter(vec![Ok(Event::default().data("[DONE]"))]);
                }

                if is_chat && is_chat_completion_ping(&event) {
                    return stream::iter(vec![Ok(Event::default().comment("keepalive"))]);
                }

                if needs_json_roundtrip {
                    // 需要转换：解析 JSON → 注入前缀 / thinking 转换 → 重序列化
                    let mut data_str = event.data;
                    if let Ok(mut value) = unsafe { simd_json::from_str::<Value>(&mut data_str) } {
                        if !prefix_applied && !special_prefix.is_empty() {
                            if let Some(delta_content) = value.pointer_mut(content_json_pointer) {
                                if let Some(s) = delta_content.as_str() {
                                    if !s.is_empty() {
                                        *delta_content = json!(format!("{}{}", special_prefix, s));
                                        prefix_applied = true;
                                    }
                                }
                            }
                        }

                        if apply_thinking {
                            if let Some(delta) = value.pointer_mut("/choices/0/delta") {
                                thinking_transformer.transform_delta(delta);
                            }
                        }

                        ensure_non_empty_choices(&mut value, is_chat);

                        if echo_inbound_model {
                            rewrite_chunk_model(&mut value, &inbound_model_name);
                        }

                        let json_str = simd_json::to_string(&value).unwrap_or_default();
                        let _ = tx.send(TimedChunk::new(json_str.clone()));
                        stream::iter(vec![Ok(Event::default().data(json_str))])
                    } else {
                        stream::iter(vec![Ok(Event::default().data(data_str))])
                    }
                } else if has_empty_choices_marker(&event.data) {
                    // Fast path 例外：结尾 usage chunk 的空 choices 需补占位，
                    // 否则严格取下标的下游客户端会越界崩溃。此分支才付出解析成本。
                    let mut data_str = event.data;
                    if let Ok(mut value) = unsafe { simd_json::from_str::<Value>(&mut data_str) } {
                        ensure_non_empty_choices(&mut value, is_chat);
                        if echo_inbound_model {
                            rewrite_chunk_model(&mut value, &inbound_model_name);
                        }
                        let json_str = simd_json::to_string(&value).unwrap_or(data_str);
                        let _ = tx.send(TimedChunk::new(json_str.clone()));
                        stream::iter(vec![Ok(Event::default().data(json_str))])
                    } else {
                        let _ = tx.send(TimedChunk::new(data_str.clone()));
                        stream::iter(vec![Ok(Event::default().data(data_str))])
                    }
                } else if echo_inbound_model && has_model_field_marker(&event.data) {
                    // 仅当 chunk 真的带 "model" 时才解析（通常只在首个 chunk 出现一次）。
                    let mut data_str = event.data;
                    if let Ok(mut value) = unsafe { simd_json::from_str::<Value>(&mut data_str) } {
                        rewrite_chunk_model(&mut value, &inbound_model_name);
                        let json_str = simd_json::to_string(&value).unwrap_or(data_str);
                        let _ = tx.send(TimedChunk::new(json_str.clone()));
                        stream::iter(vec![Ok(Event::default().data(json_str))])
                    } else {
                        let _ = tx.send(TimedChunk::new(data_str.clone()));
                        stream::iter(vec![Ok(Event::default().data(data_str))])
                    }
                } else {
                    // Fast path: 无需任何转换，直接透传 event.data
                    let _ = tx.send(TimedChunk::new(event.data.clone()));
                    stream::iter(vec![Ok(Event::default().data(event.data))])
                }
            }
            Err(e) => {
                log_stream_interruption(
                    &client_ip,
                    if is_chat {
                        "/v1/chat/completions"
                    } else {
                        "/v1/completions"
                    },
                    &model_for_error,
                    &backend_for_error,
                    &e.to_string(),
                );
                if let Some(tail) = raw_body_tail_for_error.as_ref() {
                    let (raw_bytes_len, raw_body) = match tail.lock() {
                        Ok(guard) => (guard.len(), String::from_utf8_lossy(&guard).into_owned()),
                        Err(poisoned) => {
                            let guard = poisoned.into_inner();
                            (guard.len(), String::from_utf8_lossy(&guard).into_owned())
                        }
                    };
                    if !raw_body.is_empty() {
                        debug!(
                            backend = %backend_for_error,
                            model = %model_for_error,
                            is_chat = %is_chat,
                            raw_bytes_len,
                            raw_body = ?raw_body,
                            "captured upstream response body tail after SSE stream error"
                        );
                    }
                }
                // 错误路径不再发 [DONE]（保持 OpenAI 兼容客户端既有期望），
                // 通知尾巴处的 DoneSentinel 也不要补发。
                done_flag_in_flat_map.store(true, Ordering::Relaxed);
                // OpenAI 标准: 以标准 chat.completion.chunk 格式下发错误，
                // 顶层 error 字段 + choices 带 finish_reason:"error"，不再发 [DONE]。
                let err_chunk = json!({
                    "object": "chat.completion.chunk",
                    "model": model_for_error,
                    "error": {
                        "code": "upstream_error",
                        "message": format!("upstream stream interrupted: {}", e)
                    },
                    "choices": [{
                        "index": 0,
                        "delta": {},
                        "finish_reason": "error"
                    }]
                });
                let err_str = simd_json::to_string(&err_chunk).unwrap_or_else(|_| {
                    "{\"object\":\"chat.completion.chunk\",\"error\":{\"code\":\"upstream_error\",\"message\":\"upstream stream interrupted\"},\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"error\"}]}".to_string()
                });
                // Notify the logger task that this stream failed upstream,
                // so its MetricEvent records the request as unsuccessful and
                // the success-rate metrics reflect the error.
                let _ = tx.send(TimedChunk::new(STREAM_UPSTREAM_ERROR_SENTINEL.to_string()));
                stream::iter(vec![
                    Ok(Event::default().data(err_str)),
                ])
            }
        }
    });

    // 在流尾部连接 DoneSentinel：当上游因 eventsource-stream 静默丢弃最后一个
    // 不完整事件而自然结束（Poll::Ready(None)）时，兜底补发 `[DONE]`，避免
    // 客户端永远收不到流结束标记。上游已显式发过 [DONE] 或触发了错误路径
    // 时，DoneSentinel 看到 flag 后会直接结束，不会重复也不破坏既有语义。
    let appended = sse_stream.chain(DoneSentinel {
        flag: done_flag.clone(),
        emitted: false,
    });

    // Create response and add AccessLogMeta for metrics tracking
    let mut response = Sse::new(appended)
        .keep_alive(KeepAlive::default())
        .into_response();

    response.extensions_mut().insert(AccessLogMeta {
        model: model_for_meta,
        backend: backend_for_meta,
        error: None,
        request_body: None,
    });

    Ok(response)
}

pub fn extract_error_msg(body: &Value) -> Option<String> {
    if let Some(error) = body.get("error") {
        if let Some(msg) = error.get("message").and_then(|v| v.as_str()) {
            return Some(msg.to_string());
        }
        if let Some(msg) = error.as_str() {
            return Some(msg.to_string());
        }
    }
    // 如果是扁平结构 {"error": "msg", ...}
    if let Some(msg) = body.get("error").and_then(|v| v.as_str()) {
        return Some(msg.to_string());
    }
    // 尝试直接把 body 转字符串（如果是简单的 {"error": ...}）
    // 或者如果不包含 error 字段，但 status 错了，就返回 body 的紧凑字符串
    Some(body.to_string())
}

fn is_chat_completion_ping(event: &UpstreamEvent) -> bool {
    if event.event == "ping" {
        return true;
    }

    if !event.data.contains("\"type\"") {
        return false;
    }

    serde_json::from_str::<Value>(&event.data)
        .ok()
        .is_some_and(|value| value.get("type").and_then(Value::as_str) == Some("ping"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn idle_guarded_body_stream_reports_timeout() {
        let silent = futures::stream::iter(vec![Ok::<Bytes, reqwest::Error>(Bytes::from_static(
            b"data: hi\n\n",
        ))])
        .chain(futures::stream::pending::<Result<Bytes, reqwest::Error>>());
        let mut guarded = idle_guarded_body_stream(silent, Some(Duration::from_millis(20)), None);

        assert!(guarded.next().await.expect("first chunk").is_ok());
        let next = tokio::time::timeout(Duration::from_secs(2), guarded.next())
            .await
            .expect("the idle guard must fire instead of waiting forever");
        match next {
            Some(Err(error)) => {
                assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
                assert!(
                    error.to_string().contains("between upstream SSE chunks"),
                    "{error}"
                );
            }
            other => panic!("expected an idle-timeout error, got {other:?}"),
        }
    }

    /// A slow first token is TTFT, not a stalled stream: when
    /// `STREAM_FIRST_BYTE_TIMEOUT_SEC` is unset (`0`), the idle budget must
    /// not start until the first body byte arrives.
    #[tokio::test]
    async fn slow_first_byte_is_not_capped_by_idle_timeout() {
        let delayed = futures::stream::once(async {
            tokio::time::sleep(Duration::from_millis(80)).await;
            Ok::<Bytes, reqwest::Error>(Bytes::from_static(b"data: hi\n\n"))
        })
        .chain(futures::stream::pending::<Result<Bytes, reqwest::Error>>());
        let mut guarded = idle_guarded_body_stream(delayed, Some(Duration::from_millis(10)), None);

        let first = tokio::time::timeout(Duration::from_secs(2), guarded.next())
            .await
            .expect("waiting for the first byte must not be capped by the idle timer");
        assert!(
            first.expect("first item").is_ok(),
            "the delayed first byte must be delivered"
        );
    }

    #[tokio::test]
    async fn first_byte_budget_applies_only_when_configured() {
        let delayed = futures::stream::once(async {
            tokio::time::sleep(Duration::from_millis(80)).await;
            Ok::<Bytes, reqwest::Error>(Bytes::from_static(b"data: hi\n\n"))
        });
        let mut guarded = idle_guarded_body_stream(
            delayed,
            Some(Duration::from_secs(30)),
            Some(Duration::from_millis(10)),
        );

        let error = tokio::time::timeout(Duration::from_secs(2), guarded.next())
            .await
            .expect("the configured first-byte budget must fire")
            .expect("an item must be produced")
            .expect_err("expected a first-byte timeout");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(
            error.to_string().contains("first upstream SSE byte"),
            "{error}"
        );
    }

    #[test]
    fn marker_detects_empty_choices_variants() {
        assert!(has_empty_choices_marker(r#"{"choices":[],"usage":{}}"#));
        assert!(has_empty_choices_marker(r#"{"choices": [ ] }"#));
        assert!(has_empty_choices_marker(r#"{"usage":{},"choices":[]}"#));
    }

    #[test]
    fn marker_ignores_non_empty_and_absent_choices() {
        assert!(!has_empty_choices_marker(
            r#"{"choices":[{"index":0,"delta":{"content":"hi"}}]}"#
        ));
        assert!(!has_empty_choices_marker(r#"{"usage":{}}"#));
        assert!(!has_empty_choices_marker(r#"{"choices":[{}],"note":"[]"}"#));
    }

    #[test]
    fn chat_delta_token_detection_ignores_role_only_chunks() {
        assert!(!chat_delta_has_output_tokens(&json!({})));
        assert!(!chat_delta_has_output_tokens(
            &json!({"role": "assistant", "content": ""})
        ));
        assert!(!chat_delta_has_output_tokens(&json!({"content": ""})));
        assert!(!chat_delta_has_output_tokens(&json!({
            "tool_calls": [{"index": 0, "id": "call_1", "type": "function",
                            "function": {"name": "", "arguments": ""}}]
        })));

        assert!(chat_delta_has_output_tokens(&json!({"content": "Hello"})));
        assert!(chat_delta_has_output_tokens(&json!({"reasoning": "think"})));
        assert!(chat_delta_has_output_tokens(
            &json!({"reasoning_content": "think"})
        ));
        assert!(chat_delta_has_output_tokens(&json!({"refusal": "no"})));
        assert!(chat_delta_has_output_tokens(&json!({
            "tool_calls": [{"index": 0, "function": {"name": "get_weather"}}]
        })));
        assert!(chat_delta_has_output_tokens(&json!({
            "tool_calls": [{"index": 0, "function": {"arguments": "{\"city\":"}}]
        })));
    }

    #[test]
    fn chat_empty_choices_gets_placeholder() {
        let mut v = json!({ "choices": [], "usage": { "total_tokens": 5 } });
        assert!(ensure_non_empty_choices(&mut v, true));
        assert_eq!(v["choices"][0]["index"], json!(0));
        assert!(v["choices"][0]["delta"].is_object());
        assert_eq!(v["usage"]["total_tokens"], json!(5));
    }

    #[test]
    fn completion_empty_choices_gets_text_placeholder() {
        let mut v = json!({ "choices": [] });
        assert!(ensure_non_empty_choices(&mut v, false));
        assert_eq!(v["choices"][0]["text"], json!(""));
    }

    #[test]
    fn non_empty_or_absent_choices_untouched() {
        let mut with = json!({ "choices": [{ "index": 0, "delta": {} }] });
        assert!(!ensure_non_empty_choices(&mut with, true));
        assert_eq!(with["choices"].as_array().unwrap().len(), 1);

        let mut without = json!({ "usage": {} });
        assert!(!ensure_non_empty_choices(&mut without, true));
        assert!(without.get("choices").is_none());
    }

    #[test]
    fn chat_ping_event_is_detected() {
        let event = UpstreamEvent {
            event: "ping".to_string(),
            data: "{}".to_string(),
            ..Default::default()
        };

        assert!(is_chat_completion_ping(&event));
    }

    #[test]
    fn chat_ping_payload_is_detected() {
        let event = UpstreamEvent {
            data: r#"{"type":"ping"}"#.to_string(),
            ..Default::default()
        };

        assert!(is_chat_completion_ping(&event));
    }

    #[test]
    fn normal_choices_and_error_events_are_not_detected_as_ping() {
        let choices = UpstreamEvent {
            data: r#"{"choices":[{"delta":{"content":"hi"}}]}"#.to_string(),
            ..Default::default()
        };
        let error = UpstreamEvent {
            event: "error".to_string(),
            data: r#"{"error":{"message":"upstream"}}"#.to_string(),
            ..Default::default()
        };

        assert!(!is_chat_completion_ping(&choices));
        assert!(!is_chat_completion_ping(&error));
    }

    use futures::executor::block_on;
    use futures::StreamExt;

    fn collect_done_sentinel_count(flag: Arc<AtomicBool>) -> usize {
        let mut s = DoneSentinel {
            flag,
            emitted: false,
        };
        let mut count = 0;
        block_on(async {
            while let Some(item) = s.next().await {
                let _ = item.expect("DoneSentinel never emits Err");
                count += 1;
            }
        });
        count
    }

    #[test]
    fn done_sentinel_emits_done_when_flag_unset() {
        let flag = Arc::new(AtomicBool::new(false));
        assert_eq!(collect_done_sentinel_count(flag), 1);
    }

    #[test]
    fn done_sentinel_skips_when_done_already_seen() {
        let flag = Arc::new(AtomicBool::new(true));
        assert_eq!(collect_done_sentinel_count(flag), 0);
    }

    #[test]
    fn done_sentinel_skips_after_error_path() {
        let flag = Arc::new(AtomicBool::new(true));
        assert_eq!(collect_done_sentinel_count(flag), 0);
    }

    #[test]
    fn done_sentinel_emits_at_most_once() {
        let flag = Arc::new(AtomicBool::new(false));
        let mut s = DoneSentinel {
            flag,
            emitted: false,
        };
        block_on(async {
            let first = s.next().await;
            let second = s.next().await;
            let third = s.next().await;
            assert!(first.is_some(), "first poll must emit");
            assert!(second.is_none(), "second poll must end");
            assert!(third.is_none(), "third poll must end");
        });
    }

    #[test]
    fn stream_upstream_error_sentinel_is_distinct_from_json_chunks() {
        assert!(
            serde_json::from_str::<Value>(STREAM_UPSTREAM_ERROR_SENTINEL).is_err(),
            "sentinel must not be parseable as a JSON SSE chunk"
        );
        let chunk = r#"{"object":"chat.completion.chunk","choices":[{"delta":{"content":"hi"}}]}"#;
        assert_ne!(chunk, STREAM_UPSTREAM_ERROR_SENTINEL);
        assert_ne!("[DONE]", STREAM_UPSTREAM_ERROR_SENTINEL);
    }

    #[test]
    fn terminate_on_error_stops_polling_after_first_error() {
        struct PollCountingStream {
            items: std::collections::VecDeque<Result<i32, &'static str>>,
            polls: Arc<std::sync::atomic::AtomicUsize>,
        }

        impl Stream for PollCountingStream {
            type Item = Result<i32, &'static str>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.polls.fetch_add(1, Ordering::Relaxed);
                Poll::Ready(self.items.pop_front())
            }
        }

        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let source = PollCountingStream {
            items: std::collections::VecDeque::from([Ok(1), Err("first"), Err("second"), Ok(2)]),
            polls: polls.clone(),
        };
        let mut stream = TerminateOnError::new(source);

        let items = block_on(async { stream.by_ref().collect::<Vec<_>>().await });

        assert_eq!(items, vec![Ok(1), Err("first")]);
        assert_eq!(polls.load(Ordering::Relaxed), 2);
        assert!(block_on(async { stream.next().await }).is_none());
        assert_eq!(polls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn debug_raw_body_tail_keeps_only_the_newest_bytes() {
        let mut tail = Vec::new();

        append_debug_raw_body_tail(&mut tail, &vec![b'a'; DEBUG_RAW_BODY_TAIL_LIMIT]);
        append_debug_raw_body_tail(&mut tail, b"bcdef");

        assert_eq!(tail.len(), DEBUG_RAW_BODY_TAIL_LIMIT);
        assert_eq!(&tail[DEBUG_RAW_BODY_TAIL_LIMIT - 5..], b"bcdef");
    }

    #[test]
    fn non_debug_body_stream_has_no_capture_state() {
        let (stream, capture) = make_upstream_body_stream(
            stream::iter([Ok::<Bytes, std::io::Error>(Bytes::from_static(b"chunk"))]),
            false,
        );

        assert!(capture.is_none());
        assert!(matches!(stream, UpstreamBodyStream::Passthrough(_)));
    }

    #[test]
    fn debug_body_stream_captures_received_bytes() {
        let (mut stream, capture) = make_upstream_body_stream(
            stream::iter([
                Ok::<Bytes, std::io::Error>(Bytes::from_static(b"data: first\n\n")),
                Ok::<Bytes, std::io::Error>(Bytes::from_static(b"data: second\n\n")),
            ]),
            true,
        );

        block_on(async { while stream.next().await.is_some() {} });

        let capture = capture.expect("debug capture must expose its tail");
        let tail = capture.lock().expect("capture mutex must not be poisoned");
        assert_eq!(&*tail, b"data: first\n\ndata: second\n\n");
    }

    #[test]
    fn outcome_signal_marks_completed_on_natural_end() {
        let outcome = StreamOutcome::new();
        let mut stream = OutcomeSignal::new(
            stream::iter([Ok::<i32, &'static str>(1), Ok(2)]),
            outcome.clone(),
        );

        let items = block_on(async { stream.by_ref().collect::<Vec<_>>().await });

        assert_eq!(items, vec![Ok(1), Ok(2)]);
        assert_eq!(outcome.get(), STREAM_OUTCOME_COMPLETED);
    }

    #[test]
    fn outcome_signal_marks_upstream_error_before_natural_end() {
        let outcome = StreamOutcome::new();
        let mut stream = OutcomeSignal::new(
            stream::iter([Ok::<i32, &'static str>(1), Err("boom")]),
            outcome.clone(),
        );

        let items = block_on(async { stream.by_ref().collect::<Vec<_>>().await });

        assert_eq!(items, vec![Ok(1), Err("boom")]);
        assert_eq!(outcome.get(), STREAM_OUTCOME_UPSTREAM_ERROR);
    }

    #[test]
    fn outcome_signal_drop_leaves_running() {
        let outcome = StreamOutcome::new();
        let stream =
            OutcomeSignal::new(stream::iter([Ok::<i32, &'static str>(1)]), outcome.clone());

        drop(stream);

        assert_eq!(outcome.get(), STREAM_OUTCOME_RUNNING);
    }

    #[test]
    fn outcome_to_status_maps_outcomes() {
        assert_eq!(
            outcome_to_status(STREAM_OUTCOME_COMPLETED, false),
            (200, None)
        );
        assert_eq!(
            outcome_to_status(STREAM_OUTCOME_UPSTREAM_ERROR, false),
            (502, Some("upstream stream interrupted".to_string()))
        );
        assert_eq!(
            outcome_to_status(STREAM_OUTCOME_RUNNING, false),
            (
                499,
                Some("client disconnected before stream completed".to_string())
            )
        );
        assert_eq!(outcome_to_status(STREAM_OUTCOME_RUNNING, true), (200, None));
    }
}
