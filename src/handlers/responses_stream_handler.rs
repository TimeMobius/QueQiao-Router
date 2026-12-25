use crate::app_error::AppError;
use crate::config::types::ClientConfig;
use crate::db::records::log_non_streaming_request;
use crate::handlers::log_utils::{log_stream_interruption, truncate_json};
use crate::handlers::stream_handler::{
    extract_error_msg, outcome_to_status, OutcomeSignal, StreamOutcome, TimedChunk,
    STREAM_OUTCOME_UPSTREAM_ERROR,
};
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
use eventsource_stream::Eventsource;
use futures::stream::StreamExt;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::error;

/// Responses streams open with protocol lifecycle events emitted before the model produces
/// anything, so stamping TTFT on the first event measured "time to first protocol event".
/// Replaying a real request showed `response.created` at 25 ms while the first token arrived
/// at 1378 ms, which is why these are skipped.
fn is_ttft_lifecycle_event(kind: &str) -> bool {
    matches!(
        kind,
        "response.created" | "response.in_progress" | "response.queued"
    )
}

/// Responses 流里只有 `.delta` 事件携带模型输出 token（文本、推理、工具参数等），
/// `.added` / `.done` / `.completed` 等生命周期事件不参与 decode 计时。
fn is_token_delta_event(kind: &str) -> bool {
    kind.ends_with(".delta")
}

async fn responses_stream_logger_task(
    mut rx: mpsc::UnboundedReceiver<TimedChunk>,
    app_state: Arc<AppState>,
    headers: HeaderMap,
    payload: RequestPayload,
    request_body: Value,
    client_ip: String,
    model: String,
    backend: String,
    start_time: Instant,
    endpoint: String,
    status: String,
    outcome: StreamOutcome,
) {
    let mut final_response: Option<Value> = None;
    let mut _ttft_recorded = false;
    let mut ttft_secs: Option<f64> = None;
    let mut decode_window = DecodeWindow::default();

    while let Some(TimedChunk {
        data: chunk_str,
        received_at,
    }) = rx.recv().await
    {
        // Try to parse the chunk
        let chunk: Value = match serde_json::from_str(&chunk_str) {
            Ok(v) => v,
            Err(e) => {
                error!(
                    "Failed to deserialize chunk in responses logger task: {}",
                    e
                );
                continue;
            }
        };

        let kind = chunk.get("type").and_then(|t| t.as_str()).unwrap_or("");
        if is_token_delta_event(kind) {
            decode_window.observe(received_at);
        }

        if !_ttft_recorded && !is_ttft_lifecycle_event(kind) {
            _ttft_recorded = true;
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
        }

        // Watch for response.completed event to capture final response
        if chunk.get("type").and_then(|t| t.as_str()) == Some("response.completed") {
            if let Some(response_obj) = chunk.get("response") {
                final_response = Some(response_obj.clone());
            }
        }
    }

    let has_final = final_response.is_some();
    let upstream_error = outcome.get() == STREAM_OUTCOME_UPSTREAM_ERROR;
    let (completion_tokens, prompt_tokens) = final_response
        .as_ref()
        .and_then(|r| r.get("usage"))
        .map(|u| {
            let comp = u
                .get("completion_tokens")
                .and_then(|v| v.as_u64())
                .or_else(|| u.get("output_tokens").and_then(|v| v.as_u64()));
            let prompt = u
                .get("prompt_tokens")
                .and_then(|v| v.as_u64())
                .or_else(|| u.get("input_tokens").and_then(|v| v.as_u64()));
            (comp, prompt)
        })
        .unwrap_or((None, None));

    if has_final || upstream_error {
        let (db_status, db_error) = outcome_to_status(outcome.get(), has_final);
        let log_latency_ms = start_time.elapsed().as_secs_f64() * 1000.0;
        let response_body = final_response.unwrap_or_else(|| {
            json!({
                "object": "response",
                "output": [],
                "usage": {
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "total_tokens": 0
                }
            })
        });
        log_non_streaming_request(
            &app_state,
            &headers,
            &payload,
            &request_body,
            &response_body,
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

        let total_elapsed = start_time.elapsed().as_secs_f64();
        let tps_secs = decode_window.secs();
        if let Some(sender) = get_metrics_sender() {
            let event = MetricEvent {
                endpoint,
                status,
                model: model.clone(),
                backend: backend.clone(),
                latency: total_elapsed,
                is_success: !upstream_error,
                completion_tokens,
                prompt_tokens,
                tps_secs,
            };
            let _ = sender.try_send(event);
        }
    }
}

pub async fn process_responses_streaming_response(
    app_state: Arc<AppState>,
    headers: HeaderMap,
    payload: RequestPayload,
    client_ip: String,
    response: reqwest::Response,
    client_config: &ClientConfig,
    request_body: &Value,
) -> Result<Response, AppError> {
    // Error status early-return: identical logic to chat streaming handler
    if !response.status().is_success() {
        let status = response.status();
        let body_bytes = response.bytes().await?;

        // Use simd-json for error parsing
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

    let stream = response.bytes_stream();

    // Setup logger channel
    let (tx, rx) = mpsc::unbounded_channel::<TimedChunk>();
    let app_state_clone = app_state.clone();
    let headers_clone = headers.clone();
    let payload_clone = payload.clone();
    let request_body_clone = request_body.clone();
    let client_ip_clone = client_ip.clone();
    let model_name = payload.get_model().to_string();
    let backend_name = client_config.name.clone();
    let model_for_error = model_name.clone();
    let backend_for_error = backend_name.clone();
    let stream_start_time = Instant::now();
    let outcome = StreamOutcome::new();
    let outcome_for_logger = outcome.clone();

    // Spawn logger task
    tokio::spawn(async move {
        responses_stream_logger_task(
            rx,
            app_state_clone,
            headers_clone,
            payload_clone,
            request_body_clone,
            client_ip_clone,
            model_name,
            backend_name,
            stream_start_time,
            "/v1/responses".to_string(),
            "200".to_string(),
            outcome_for_logger,
        )
        .await;
    });

    // SSE forwarding: preserve event type, forward data verbatim
    //
    // `model_echo: inbound`（默认关闭）时，仅在 chunk 真的带 "model" 的极少数情况
    // 才做一次 JSON 解析改写（Responses API 的模型名在 `response.model`），
    // 其余 chunk 依旧逐字透传，保持零解析热路径。
    let echo_inbound_model = client_config.model_echo == crate::config::types::ModelEcho::Inbound;
    let inbound_model_for_echo = model_for_error.clone();
    let sse_stream = OutcomeSignal::new(stream.eventsource(), outcome).map(move |result| {
        match result {
            Ok(event) => {
                // Send data to logger channel (best-effort, ignore send errors)
                let _ = tx.send(TimedChunk::new(event.data.clone()));

                let data = if echo_inbound_model && event.data.contains("\"model\"") {
                    match serde_json::from_str::<Value>(&event.data) {
                        Ok(mut value) => {
                            if let Some(obj) = value.as_object_mut() {
                                if obj.contains_key("model") {
                                    obj.insert("model".to_string(), json!(inbound_model_for_echo));
                                }
                                if let Some(response) =
                                    obj.get_mut("response").and_then(|r| r.as_object_mut())
                                {
                                    if response.contains_key("model") {
                                        response.insert(
                                            "model".to_string(),
                                            json!(inbound_model_for_echo),
                                        );
                                    }
                                }
                            }
                            serde_json::to_string(&value).unwrap_or(event.data)
                        }
                        Err(_) => event.data,
                    }
                } else {
                    event.data
                };

                // Preserve the SSE event type field
                let mut out = Event::default().data(data);
                if !event.event.is_empty() {
                    out = out.event(event.event);
                }
                Ok::<_, std::io::Error>(out)
            }
            Err(e) => {
                log_stream_interruption(
                    &client_ip,
                    "/v1/responses",
                    &model_for_error,
                    &backend_for_error,
                    &e.to_string(),
                );
                // Responses API 标准: type:"error" typed event 格式
                let err_data = json!({
                    "type": "error",
                    "code": "upstream_error",
                    "message": format!("upstream stream interrupted: {}", e),
                    "param": null
                })
                .to_string();
                return Ok::<_, std::io::Error>(Event::default().event("error").data(err_data));
            }
        }
    });

    // Create SSE response
    let mut response = Sse::new(sse_stream)
        .keep_alive(KeepAlive::default())
        .into_response();

    // Inject AccessLogMeta
    response.extensions_mut().insert(AccessLogMeta {
        model: payload.get_model().to_string(),
        backend: client_config.name.clone(),
        error: None,
        request_body: None,
    });

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::is_token_delta_event;
    use super::is_ttft_lifecycle_event;

    #[test]
    fn lifecycle_events_are_not_the_first_token() {
        assert!(is_ttft_lifecycle_event("response.created"));
        assert!(is_ttft_lifecycle_event("response.in_progress"));
        assert!(is_ttft_lifecycle_event("response.queued"));
    }

    #[test]
    fn output_events_are_the_first_token() {
        assert!(!is_ttft_lifecycle_event("response.output_item.added"));
        assert!(!is_ttft_lifecycle_event("response.reasoning_text.delta"));
        assert!(!is_ttft_lifecycle_event("response.output_text.delta"));
        assert!(!is_ttft_lifecycle_event("response.completed"));
        assert!(!is_ttft_lifecycle_event(""));
    }

    #[test]
    fn decode_timing_counts_only_delta_events() {
        assert!(is_token_delta_event("response.output_text.delta"));
        assert!(is_token_delta_event("response.reasoning_text.delta"));
        assert!(is_token_delta_event(
            "response.function_call_arguments.delta"
        ));
        assert!(!is_token_delta_event("response.output_item.added"));
        assert!(!is_token_delta_event("response.output_text.done"));
        assert!(!is_token_delta_event("response.completed"));
        assert!(!is_token_delta_event(""));
    }
}
