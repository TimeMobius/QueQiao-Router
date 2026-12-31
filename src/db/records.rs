use axum::http::HeaderMap;
use chrono::Local;
use serde_json::Value;
use std::sync::Arc;
use tracing::{debug, error};

use crate::config::types::AuditLogConfig;
use crate::db::engine::{DbError, Value as DbValue};
use crate::db::extract::{body_session_meta, extract_request, extract_response, header_meta};
use crate::db::store::{opt_int, opt_real, opt_text, AuditStore};
use crate::db::writer::{AuditItem, AuditPayload};
use crate::models::requests::{MessageContent, RequestPayload};
use crate::state::app_state::AppState;

/// Returns a static string label for the request type based on the payload variant.
fn request_type_label(payload: &RequestPayload) -> &'static str {
    match payload {
        RequestPayload::Chat(_) => "chat.completions",
        RequestPayload::Completion(_) => "text_completion",
        RequestPayload::Embedding(_) => "embeddings",
        RequestPayload::Rerank(_) => "rerank",
        RequestPayload::Score(_) => "score",
        RequestPayload::Classify(_) => "classify",
        RequestPayload::SystemOne(_) => "systemone",
        RequestPayload::Responses(_) => "responses",
        RequestPayload::AnthropicMessages(_) => "anthropic.messages",
    }
}

/// 由调用点提供的运行期审计信息（时延、状态、后端等）。
#[derive(Debug, Default, Clone)]
pub struct LogMeta {
    pub latency_ms: Option<f64>,
    pub ttft_ms: Option<f64>,
    pub upstream_ms: Option<f64>,
    pub stream_ms: Option<f64>,
    pub status: Option<i64>,
    pub backend: Option<String>,
    pub endpoint: Option<String>,
    pub error: Option<String>,
    pub retry_count: Option<i64>,
}

#[derive(Debug, Default)]
pub struct Record {
    pub time: String,
    pub time_ms: i64,
    pub ip: String,
    pub method: Option<String>,
    pub endpoint: Option<String>,
    pub model: String,
    pub r#type: String,
    pub backend: Option<String>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub request_id: Option<String>,
    pub session_affinity: Option<String>,
    pub user_agent: Option<String>,
    pub client_name: Option<String>,
    pub client_version: Option<String>,
    pub api_key: Option<String>,
    pub status: Option<i64>,
    pub error: Option<String>,
    pub retry_count: Option<i64>,
    pub finish_reason: Option<String>,
    pub latency_ms: Option<f64>,
    pub ttft_ms: Option<f64>,
    pub upstream_ms: Option<f64>,
    pub stream_ms: Option<f64>,
    pub completion_tokens: i32,
    pub prompt_tokens: i32,
    pub total_tokens: i32,
    pub tool: bool,
    pub multimodal: bool,
    pub request_bytes: i64,
    pub response_bytes: i64,
    pub prompt_bytes: i64,
    pub request_tail_bytes: i64,
    pub answer_bytes: i64,
    pub message_count: i64,
    pub system_count: i64,
    pub tool_count: i64,
    pub assistant_count: i64,
    pub tool_result_count: i64,
    pub image_count: i64,
    pub prompt: String,
    pub request_tail: String,
    pub answer: String,
    pub tool_names: String,
}

/// 记录请求到数据库（入有界队列，由单写任务批量提交）。
///
/// `payload` 为 `None` 表示本次不保存原文（`audit_log.raw_data=false`）。
pub async fn log_request(
    app_state: &Arc<AppState>,
    record: Record,
    payload: Option<AuditPayload>,
) -> Result<(), DbError> {
    crate::db::rotate_if_needed(app_state, record.time_ms).await;
    let item = AuditItem { record, payload };
    if app_state.audit_writer.enqueue(item).await {
        return Ok(());
    }
    if !app_state.audit_attached().await {
        // standby 期间丢弃是**预期**行为（计数见 `db_write_dropped` 与 `/health`），
        // 不要在每个请求上打 ERROR 刷日志。
        debug!("audit database is not attached (standby); record dropped");
        return Ok(());
    }
    Err(DbError::Shape(
        "audit write queue is full; record dropped".to_string(),
    ))
}

fn search_text(record: &Record) -> String {
    build_search_text(&record.prompt, &record.request_tail, &record.answer)
}

/// Concatenated text used by the FTS index.
///
/// `AUDIT_FTS_PROMPT_BYTES` / `_TAIL_BYTES` / `_ANSWER_BYTES` bound each field
/// (0 disables the cap); `AUDIT_FTS_MAX_BYTES` adds a global cap. Indexing the
/// full prompt/answer is the dominant write cost on large audit rows.
pub fn build_search_text(prompt: &str, request_tail: &str, answer: &str) -> String {
    static LIMITS: once_cell::sync::Lazy<FtsLimits> =
        once_cell::sync::Lazy::new(FtsLimits::from_env);
    let limits = &*LIMITS;
    let prompt = head_bytes(prompt, limits.prompt);
    let tail = tail_bytes(request_tail, limits.tail);
    let answer = head_bytes(answer, limits.answer);
    let mut text = format!("{prompt}\n{tail}\n{answer}");
    if limits.global > 0 && text.len() > limits.global {
        let mut end = limits.global;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

struct FtsLimits {
    prompt: usize,
    tail: usize,
    answer: usize,
    global: usize,
}

impl FtsLimits {
    fn from_env() -> Self {
        Self {
            prompt: env_bytes("AUDIT_FTS_PROMPT_BYTES", 512),
            tail: env_bytes("AUDIT_FTS_TAIL_BYTES", 512),
            answer: env_bytes("AUDIT_FTS_ANSWER_BYTES", 512),
            global: env_bytes("AUDIT_FTS_MAX_BYTES", 0),
        }
    }
}

fn env_bytes(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn head_bytes(value: &str, limit: usize) -> &str {
    if limit == 0 || value.len() <= limit {
        return value;
    }
    let mut end = limit;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn tail_bytes(value: &str, limit: usize) -> &str {
    if limit == 0 || value.len() <= limit {
        return value;
    }
    let mut start = value.len() - limit;
    while !value.is_char_boundary(start) {
        start += 1;
    }
    &value[start..]
}

pub(crate) fn record_params(record: &Record, id: i64) -> Vec<DbValue> {
    vec![
        DbValue::Integer(id),
        DbValue::Text(record.time.clone()),
        DbValue::Integer(record.time_ms),
        DbValue::Text(record.ip.clone()),
        opt_text(record.method.as_deref()),
        opt_text(record.endpoint.as_deref()),
        DbValue::Text(record.r#type.clone()),
        DbValue::Text(record.model.clone()),
        opt_text(record.backend.as_deref()),
        opt_text(record.session_id.as_deref()),
        opt_text(record.parent_session_id.as_deref()),
        opt_text(record.request_id.as_deref()),
        opt_text(record.session_affinity.as_deref()),
        opt_text(record.user_agent.as_deref()),
        opt_text(record.client_name.as_deref()),
        opt_text(record.client_version.as_deref()),
        opt_text(record.api_key.as_deref()),
        opt_int(record.status),
        opt_text(record.error.as_deref()),
        opt_int(record.retry_count),
        opt_text(record.finish_reason.as_deref()),
        opt_real(record.latency_ms),
        opt_real(record.ttft_ms),
        opt_real(record.upstream_ms),
        opt_real(record.stream_ms),
        DbValue::Integer(record.completion_tokens as i64),
        DbValue::Integer(record.prompt_tokens as i64),
        DbValue::Integer(record.total_tokens as i64),
        DbValue::Integer(i64::from(record.tool)),
        DbValue::Integer(i64::from(record.multimodal)),
        DbValue::Integer(record.request_bytes),
        DbValue::Integer(record.response_bytes),
        DbValue::Integer(record.prompt_bytes),
        DbValue::Integer(record.request_tail_bytes),
        DbValue::Integer(record.answer_bytes),
        DbValue::Integer(record.message_count),
        DbValue::Integer(record.system_count),
        DbValue::Integer(record.tool_count),
        DbValue::Integer(record.assistant_count),
        DbValue::Integer(record.tool_result_count),
        DbValue::Integer(record.image_count),
        DbValue::Text(record.prompt.clone()),
        DbValue::Text(record.request_tail.clone()),
        DbValue::Text(record.answer.clone()),
        DbValue::Text(record.tool_names.clone()),
        DbValue::Text(search_text(record)),
    ]
}

pub(crate) fn payload_params(
    record_id: i64,
    request: &crate::db::payload::Compressed,
    response: &crate::db::payload::Compressed,
    headers: &crate::db::payload::Compressed,
) -> Vec<DbValue> {
    vec![
        DbValue::Integer(record_id),
        DbValue::Text(request.codec.clone()),
        opt_text(request.dict_id.as_deref()),
        DbValue::Blob(request.bytes.clone()),
        DbValue::Blob(response.bytes.clone()),
        DbValue::Blob(headers.bytes.clone()),
        DbValue::Integer(request.raw_len),
        DbValue::Integer(response.raw_len),
        DbValue::Integer(headers.raw_len),
    ]
}

#[derive(Debug, Default)]
pub struct StoredPayload {
    pub request: String,
    pub response: String,
    pub headers: String,
}

/// 未解压的原始正文（导出多线程场景：DB 读串行取出压缩字节，解压/解析交给工作线程，
/// 避免把 CPU 密集的解压放进持有 DB 连接的串行路径）。
#[derive(Debug, Default, Clone)]
pub struct RawPayload {
    pub codec: String,
    pub dict_id: Option<String>,
    pub request: Option<Vec<u8>>,
    pub response: Option<Vec<u8>>,
}

const PAYLOAD_BATCH_IDS: usize = 400;

/// 在指定库上批量读取压缩正文，不解压。读取仍通过单个 reader/query 串行进行，
/// 每个 SQL 最多 400 个 id，避免逐记录获取连接和执行查询。
pub async fn load_raw_payloads_from(
    store: &AuditStore,
    record_ids: &[i64],
) -> Result<std::collections::HashMap<i64, RawPayload>, DbError> {
    let mut result = std::collections::HashMap::with_capacity(record_ids.len());
    let mut ids = record_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();

    for batch in ids.chunks(PAYLOAD_BATCH_IDS) {
        if batch.is_empty() {
            continue;
        }
        let marks = std::iter::repeat_n("?", batch.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT record_id, codec, dict_id, request, response FROM payloads WHERE record_id IN ({marks})"
        );
        let params = batch.iter().copied().map(DbValue::Integer).collect();
        for row in store.query(&sql, params).await? {
            let mut values = row.into_values().into_iter();
            let (Some(DbValue::Integer(id)), Some(DbValue::Text(codec))) =
                (values.next(), values.next())
            else {
                continue;
            };
            let dict_id = match values.next() {
                Some(DbValue::Text(v)) => Some(v),
                _ => None,
            };
            let blob = |v| match v {
                Some(DbValue::Blob(v)) => Some(v),
                _ => None,
            };
            let request = blob(values.next());
            let response = blob(values.next());
            result.insert(
                id,
                RawPayload {
                    codec,
                    dict_id,
                    request,
                    response,
                },
            );
        }
    }
    Ok(result)
}

/// Compatibility wrapper for single-record callers.
pub async fn load_raw_payload_from(store: &AuditStore, record_id: i64) -> Option<RawPayload> {
    load_raw_payloads_from(store, &[record_id])
        .await
        .ok()?
        .remove(&record_id)
}

pub async fn load_payload(app_state: &Arc<AppState>, record_id: i64) -> Option<StoredPayload> {
    let store = app_state.active_db().await?;
    load_payload_from(&store, record_id).await
}

/// 在指定库上加载并解压记录正文（供跨月归档详情复用）。
pub async fn load_payload_from(store: &AuditStore, record_id: i64) -> Option<StoredPayload> {
    let row = store
        .query_one(
            "SELECT codec, dict_id, request, response, headers FROM payloads WHERE record_id = ?",
            vec![DbValue::Integer(record_id)],
        )
        .await
        .ok()??;

    let codec = row.get_str(0).ok()?.to_string();
    let dict_id = row.get_opt_str(1).ok()?.map(str::to_string);
    let decode = |idx: usize| -> String {
        row.get_opt_blob(idx)
            .ok()
            .flatten()
            .and_then(|b| crate::db::payload::decompress(&codec, dict_id.as_deref(), b))
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .unwrap_or_default()
    };

    Some(StoredPayload {
        request: decode(2),
        response: decode(3),
        headers: decode(4),
    })
}

/// 为非流式请求记录审计日志。
///
/// 写入范围由当前（可热重载的）[`AuditLogConfig`] 决定：
/// - `enabled=false`：直接返回，连记录都不构造；
/// - `content=false`：不写 `Prompt` / `RequestTail` / `Answer` / `SearchText`；
/// - `raw_data=false`：不写 `payloads` 表（请求体 / 响应体 / 请求头）。
pub async fn log_non_streaming_request(
    app_state: &Arc<AppState>,
    headers: &HeaderMap,
    request_payload: &RequestPayload,
    request_body: &Value,
    response_body: &Value,
    client_ip: String,
    meta: LogMeta,
) {
    // 配置可热重载，因此每次落库前读取当前策略；总开关关闭时不做任何提取。
    let policy = app_state.config_manager.get_config_guard().await.audit_log;
    let Some((record, payload)) = build_record(
        headers,
        request_payload,
        request_body,
        response_body,
        client_ip,
        meta,
        policy,
    ) else {
        return;
    };

    if let Err(e) = log_request(app_state, record, payload).await {
        error!("Failed to log request to database: {}", e);
    }
}

/// 按审计策略构造一条记录与可选的原文 payload。
///
/// 返回 `None` 表示 `audit_log.enabled=false`，调用方不应写库。
#[allow(clippy::too_many_arguments)]
fn build_record(
    headers: &HeaderMap,
    payload: &RequestPayload,
    request_body: &Value,
    response_body: &Value,
    client_ip: String,
    meta: LogMeta,
    policy: AuditLogConfig,
) -> Option<(Record, Option<AuditPayload>)> {
    if !policy.enabled {
        return None;
    }
    let store_content = policy.stores_content();
    let store_raw_data = policy.stores_raw_data();

    let header = header_meta(headers);
    // 请求头里没有会话标识时，回落到请求体：DSH 的 `dsh_session_log.session`
    // （父会话 id **只**在这里）与 OpenAI 兼容端的 `prompt_cache_key`。
    // 写入的是**现有**的 SessionId / ParentSessionId 列，不新增表结构。
    let dsh = body_session_meta(request_body);
    let session_id = header.session_id.or(dsh.session_id);
    let parent_session_id = header.parent_session_id.or(dsh.parent_session_id);
    let mut req = extract_request(payload);
    let mut resp = extract_response(response_body);
    if !store_content {
        // 正文摘要一律不落库；原文字段由 `store_raw_data` 单独决定（且已被
        // `stores_raw_data()` 强制关闭，因为原文同样包含正文）。
        req.prompt.clear();
        req.request_tail.clear();
        resp.answer.clear();
    }

    let usage = response_body.get("usage");
    let prompt_tokens = usage
        .and_then(|u| u.get("prompt_tokens").and_then(|t| t.as_u64()))
        .or_else(|| usage.and_then(|u| u.get("input_tokens").and_then(|t| t.as_u64())))
        .unwrap_or(0);
    let completion_tokens = usage
        .and_then(|u| u.get("completion_tokens").and_then(|t| t.as_u64()))
        .or_else(|| usage.and_then(|u| u.get("output_tokens").and_then(|t| t.as_u64())))
        .unwrap_or(0);
    let total_tokens = usage
        .and_then(|u| u.get("total_tokens"))
        .and_then(|t| t.as_u64())
        .unwrap_or(0);

    let request_type = request_type_label(payload);

    let tool_used = request_body.get("tools").is_some();

    let is_multimodal = if let RequestPayload::Chat(p) = payload {
        p.messages.iter().any(|m| {
            if let Some(MessageContent::Array(content_array)) = &m.content {
                content_array.iter().any(|item| item.r#type == "image_url")
            } else {
                false
            }
        })
    } else {
        false
    };

    // 字节数是元数据，即使不保存原文也保留，便于观察请求体积。
    let request_str = serde_json::to_string(request_body).unwrap_or_default();
    let response_str = serde_json::to_string(response_body).unwrap_or_default();

    let now = Local::now();
    let record = Record {
        time: now.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
        time_ms: now.timestamp_millis(),
        ip: client_ip,
        method: None,
        endpoint: meta
            .endpoint
            .clone()
            .or_else(|| payload.get_endpoint().map(str::to_string)),
        model: payload.get_model().to_string(),
        r#type: request_type.to_string(),
        backend: meta.backend.clone(),
        session_id,
        parent_session_id,
        request_id: header.request_id,
        session_affinity: header.session_affinity,
        user_agent: header.user_agent,
        client_name: header.client_name,
        client_version: header.client_version,
        api_key: header.api_key,
        status: meta.status,
        error: meta.error.clone(),
        retry_count: meta.retry_count,
        finish_reason: resp.finish_reason,
        latency_ms: meta.latency_ms,
        ttft_ms: meta.ttft_ms,
        upstream_ms: meta.upstream_ms,
        stream_ms: meta.stream_ms,
        completion_tokens: completion_tokens.try_into().unwrap_or_default(),
        prompt_tokens: prompt_tokens.try_into().unwrap_or_default(),
        total_tokens: total_tokens.try_into().unwrap_or_default(),
        tool: tool_used,
        multimodal: is_multimodal,
        request_bytes: request_str.len() as i64,
        response_bytes: response_str.len() as i64,
        prompt_bytes: req.prompt_bytes,
        request_tail_bytes: req.request_tail_bytes,
        answer_bytes: resp.answer_bytes,
        message_count: req.message_count,
        system_count: req.system_count,
        tool_count: req.tool_count,
        assistant_count: req.assistant_count,
        tool_result_count: req.tool_result_count,
        image_count: req.image_count,
        prompt: req.prompt,
        request_tail: req.request_tail,
        answer: resp.answer,
        tool_names: resp.tool_names,
    };

    let payload = store_raw_data.then(|| {
        let headers_json = serde_json::to_string(
            &headers
                .iter()
                .map(|(k, v)| {
                    (
                        k.to_string(),
                        serde_json::Value::String(v.to_str().unwrap_or("").to_string()),
                    )
                })
                .collect::<serde_json::Map<_, _>>(),
        )
        .unwrap_or_default();
        AuditPayload {
            request: crate::db::payload::compress(request_str.as_bytes()),
            response: crate::db::payload::compress(response_str.as_bytes()),
            headers: crate::db::payload::compress(headers_json.as_bytes()),
        }
    });

    Some((record, payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::extract::body_session_meta;
    use crate::models::requests::{
        AnthropicMessagesRequest, ChatCompletionRequest, ClassifyRequest, CompletionRequest,
        EmbeddingRequest, RerankRequest, ResponsesRequest, ScoreRequest, SystemOneRequest,
    };
    use axum::http::HeaderValue;

    fn make_chat_payload() -> RequestPayload {
        RequestPayload::Chat(ChatCompletionRequest {
            model: "gpt-4".to_string(),
            messages: vec![],
            stream: None,
            temperature: None,
            max_tokens: None,
            stop: None,
            tools: None,
            chat_template_kwargs: None,
            stream_options: None,
            logprobs: None,
            top_logprobs: None,
            prompt_cache_key: None,
            prompt_cache_retention: None,
            top_p: None,
            frequency_penalty: None,
            presence_penalty: None,
            repetition_penalty: None,
            seed: None,
            extra: serde_json::Map::new(),
        })
    }

    fn make_completion_payload() -> RequestPayload {
        RequestPayload::Completion(CompletionRequest {
            model: "gpt-3.5-turbo".to_string(),
            prompt: "Hello".to_string(),
            stream: None,
            temperature: None,
            max_tokens: None,
            stop: None,
            stream_options: None,
            logprobs: None,
            prompt_logprobs: None,
            echo: None,
            extra: serde_json::Map::new(),
        })
    }

    fn make_embedding_payload() -> RequestPayload {
        RequestPayload::Embedding(EmbeddingRequest {
            model: "text-embedding-ada-002".to_string(),
            input: serde_json::json!("Hello world"),
            encoding_format: None,
            dimensions: None,
            user: None,
            extra: serde_json::Map::new(),
        })
    }

    fn make_rerank_payload() -> RequestPayload {
        RequestPayload::Rerank(RerankRequest {
            model: "rerank-model".to_string(),
            query: "test query".to_string(),
            documents: vec!["doc1".to_string(), "doc2".to_string()],
            top_n: None,
            extra: serde_json::Map::new(),
        })
    }

    fn make_score_payload() -> RequestPayload {
        RequestPayload::Score(ScoreRequest {
            model: "score-model".to_string(),
            text_1: serde_json::json!("text1"),
            text_2: serde_json::json!("text2"),
            extra: serde_json::Map::new(),
        })
    }

    fn make_classify_payload() -> RequestPayload {
        RequestPayload::Classify(ClassifyRequest {
            model: "classify-model".to_string(),
            input: serde_json::json!("input text"),
            extra: serde_json::Map::new(),
        })
    }

    fn make_systemone_payload() -> RequestPayload {
        RequestPayload::SystemOne(SystemOneRequest {
            model: "typesafe/jev-1.13".to_string(),
            state: serde_json::json!("state text"),
            questions: serde_json::json!({"refund": {"type": "noul"}}),
            extra: serde_json::Map::new(),
        })
    }

    fn make_responses_payload() -> RequestPayload {
        RequestPayload::Responses(ResponsesRequest {
            model: "gpt-4".to_string(),
            input: serde_json::json!("Hello"),
            stream: None,
            extra: serde_json::Map::new(),
        })
    }

    fn make_anthropic_messages_payload() -> RequestPayload {
        RequestPayload::AnthropicMessages(AnthropicMessagesRequest {
            model: "claude-sonnet-4-20250514".to_string(),
            stream: None,
            extra: serde_json::Map::new(),
        })
    }

    // ---- 会话标识：请求头与请求体的合并口径 ----
    //
    // 这里锁定 `log_non_streaming_request` 里的合并规则：请求头优先，请求体补空缺。
    // 两条通道的来源不同（头：x-session-id 及别名；体：dsh_session_log / prompt_cache_key），
    // 且父会话 id **只**可能来自请求体，因此必须分别验证。

    fn merged_session_ids(headers: &HeaderMap, body: &Value) -> (Option<String>, Option<String>) {
        let header = header_meta(headers);
        let body_meta = body_session_meta(body);
        (
            header.session_id.or(body_meta.session_id),
            header.parent_session_id.or(body_meta.parent_session_id),
        )
    }

    #[test]
    fn header_session_id_wins_over_body() {
        let mut headers = HeaderMap::new();
        headers.insert("x-session-id", HeaderValue::from_static("from-header"));
        let body = serde_json::json!({"prompt_cache_key": "from-body"});
        let (session, _) = merged_session_ids(&headers, &body);
        assert_eq!(session.as_deref(), Some("from-header"));
    }

    #[test]
    fn body_session_id_fills_gap_when_header_absent() {
        let headers = HeaderMap::new();
        let body = serde_json::json!({"prompt_cache_key": "from-body"});
        let (session, parent) = merged_session_ids(&headers, &body);
        assert_eq!(session.as_deref(), Some("from-body"));
        assert_eq!(parent, None);
    }

    #[test]
    fn parent_session_id_only_comes_from_body() {
        // DSH 从不发送 x-parent-session-id；父会话 id 只能从 dsh_session_log 取。
        let headers = HeaderMap::new();
        let body = serde_json::json!({
            "dsh_session_log": {
                "session": {"id": "child", "parentSession": "parent"}
            }
        });
        let (session, parent) = merged_session_ids(&headers, &body);
        assert_eq!(session.as_deref(), Some("child"));
        assert_eq!(parent.as_deref(), Some("parent"));
    }

    #[test]
    fn explicit_parent_header_wins_over_body() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-parent-session-id",
            HeaderValue::from_static("header-parent"),
        );
        let body = serde_json::json!({
            "dsh_session_log": {"session": {"id": "child", "parentSession": "body-parent"}}
        });
        let (_, parent) = merged_session_ids(&headers, &body);
        assert_eq!(parent.as_deref(), Some("header-parent"));
    }

    #[test]
    fn no_identity_anywhere_yields_none() {
        let headers = HeaderMap::new();
        let body = serde_json::json!({"model": "m", "messages": []});
        assert_eq!(merged_session_ids(&headers, &body), (None, None));
    }

    // ---- 审计日志开关 (audit_log) ----

    fn audit_payload() -> RequestPayload {
        RequestPayload::Chat(
            serde_json::from_value(serde_json::json!({
                "model": "gpt-4",
                "messages": [{"role": "user", "content": "hello audit"}]
            }))
            .expect("deserialize chat request"),
        )
    }

    fn audit_request_body() -> Value {
        serde_json::json!({
            "model": "gpt-4",
            "messages": [{"role": "user", "content": "hello audit"}]
        })
    }

    fn audit_response_body() -> Value {
        serde_json::json!({
            "choices": [{
                "message": {"role": "assistant", "content": "hi from audit"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 3, "completion_tokens": 4, "total_tokens": 7}
        })
    }

    fn build_audit_record(policy: AuditLogConfig) -> Option<(Record, Option<AuditPayload>)> {
        build_record(
            &HeaderMap::new(),
            &audit_payload(),
            &audit_request_body(),
            &audit_response_body(),
            "127.0.0.1".to_string(),
            LogMeta {
                status: Some(200),
                backend: Some("mock".to_string()),
                ..Default::default()
            },
            policy,
        )
    }

    #[test]
    fn full_policy_records_content_and_raw_payload() {
        let (record, payload) = build_audit_record(AuditLogConfig::default()).expect("record");
        assert_eq!(record.prompt, "hello audit");
        assert_eq!(record.request_tail, "hello audit");
        assert!(record.answer.contains("hi from audit"));
        assert_eq!(record.finish_reason.as_deref(), Some("stop"));
        assert_eq!(record.prompt_tokens, 3);
        assert_eq!(record.completion_tokens, 4);
        assert!(record.request_bytes > 0);
        let payload = payload.expect("raw payload");
        assert!(payload.request.raw_len > 0);
        assert!(payload.response.raw_len > 0);
        assert!(payload.headers.raw_len > 0);
    }

    #[test]
    fn content_off_clears_text_but_keeps_metadata() {
        let policy = AuditLogConfig {
            content: false,
            raw_data: true,
            ..Default::default()
        };
        let (record, payload) = build_audit_record(policy).expect("record");
        assert!(record.prompt.is_empty());
        assert!(record.request_tail.is_empty());
        assert!(record.answer.is_empty());
        // 元数据保留：模型、状态、计数、体积、结束原因
        assert_eq!(record.model, "gpt-4");
        assert_eq!(record.status, Some(200));
        assert_eq!(record.message_count, 1);
        assert!(record.prompt_bytes > 0);
        assert!(record.request_bytes > 0);
        assert_eq!(record.finish_reason.as_deref(), Some("stop"));
        assert!(
            payload.is_none(),
            "content=false must disable raw payloads as well"
        );
    }

    #[test]
    fn raw_data_off_keeps_content_but_drops_payload() {
        let policy = AuditLogConfig {
            raw_data: false,
            ..Default::default()
        };
        let (record, payload) = build_audit_record(policy).expect("record");
        assert_eq!(record.prompt, "hello audit");
        assert!(record.answer.contains("hi from audit"));
        assert!(payload.is_none());
    }

    #[test]
    fn disabled_policy_skips_record_construction() {
        let policy = AuditLogConfig {
            enabled: false,
            ..Default::default()
        };
        assert!(build_audit_record(policy).is_none());
    }

    #[test]
    fn test_request_type_label_chat() {
        assert_eq!(request_type_label(&make_chat_payload()), "chat.completions");
    }

    #[test]
    fn test_request_type_label_completion() {
        assert_eq!(
            request_type_label(&make_completion_payload()),
            "text_completion"
        );
    }

    #[test]
    fn test_request_type_label_embedding() {
        assert_eq!(request_type_label(&make_embedding_payload()), "embeddings");
    }

    #[test]
    fn test_request_type_label_rerank() {
        assert_eq!(request_type_label(&make_rerank_payload()), "rerank");
    }

    #[test]
    fn test_request_type_label_score() {
        assert_eq!(request_type_label(&make_score_payload()), "score");
    }

    #[test]
    fn test_request_type_label_classify() {
        assert_eq!(request_type_label(&make_classify_payload()), "classify");
    }

    #[test]
    fn test_request_type_label_systemone() {
        assert_eq!(request_type_label(&make_systemone_payload()), "systemone");
    }

    #[test]
    fn test_request_type_label_responses() {
        assert_eq!(request_type_label(&make_responses_payload()), "responses");
    }

    #[test]
    fn test_request_type_label_anthropic_messages() {
        assert_eq!(
            request_type_label(&make_anthropic_messages_payload()),
            "anthropic.messages"
        );
    }
}
