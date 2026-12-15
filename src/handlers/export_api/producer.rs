//! 导出生产者：**专用线程 + 独立 `current_thread` runtime** 上的游标循环。
//!
//! 与主 runtime 之间只通过有界 `mpsc` 传递已序列化的字节：
//! - 解压、归一化、序列化都在本线程完成，不占 tokio worker；
//! - 有界 channel 提供背压；客户端断开 → `send` 失败 → 循环立即退出；
//! - 每页开始前读一次审计写队列水位，按 [`AdaptiveThrottle`] 自适应降速。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Bytes;
use serde_json::{json, Value};
use tokio::sync::mpsc::Sender;
use tokio::sync::OwnedSemaphorePermit;

use crate::db::records::load_payload_from;
use crate::db::records_query::{query_records_multi_opts, ListParams, ShardInput};
use crate::db::store::AuditStore;
use crate::db::writer::AuditWriter;
use crate::handlers::export_api::adapter::{
    adapt_with, estimate_tokens, normalized_tools, truncate, Adapted, ImagesMode, Options,
    ReasoningMode, Skip, TruncatePolicy,
};
use crate::handlers::export_api::throttle::{AdaptiveThrottle, Level, PageSizer, ThrottleConfig};

type ZstdEncoder = zstd::stream::write::Encoder<'static, Vec<u8>>;

/// 导出的行为参数（已在 handler 侧校验过）。
#[derive(Debug, Clone)]
pub(crate) struct JobOptions {
    pub meta_inline: bool,
    pub truncate_policy: Option<TruncatePolicy>,
    pub max_context_tokens: i64,
    pub finish_reasons: Vec<String>,
    pub min_tokens: i64,
    pub max_tokens: i64,
    pub dedup: bool,
    /// `reasoning_content` 处理方式。
    pub reasoning: ReasoningMode,
    /// 图片处理方式。
    pub images: ImagesMode,
    pub compress_zstd: bool,
    pub page_limit: i64,
    pub throttle: ThrottleConfig,
}

/// 一次导出任务的全部输入。
pub(crate) struct Job {
    pub active: Arc<AuditStore>,
    pub archives: Vec<ShardInput>,
    pub list: ListParams,
    pub opts: JobOptions,
    pub writer: Arc<AuditWriter>,
    pub export_id: String,
}

/// 在专用线程上启动生产者。失败只在启动阶段（线程创建）出现。
pub(crate) fn spawn(
    job: Job,
    tx: Sender<Result<Bytes, std::io::Error>>,
    permit: OwnedSemaphorePermit,
) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("qq-export".to_string())
        .spawn(move || {
            // 任务结束才释放并发名额
            let _permit = permit;
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => {
                    tracing::error!(%error, "export runtime build failed");
                    return;
                }
            };
            rt.block_on(run(job, tx));
        })
        .map(|_| ())
}

async fn run(job: Job, tx: Sender<Result<Bytes, std::io::Error>>) {
    let started = Instant::now();
    let mut stores: HashMap<String, Arc<AuditStore>> = HashMap::new();
    stores.insert("active".to_string(), job.active.clone());
    for a in &job.archives {
        stores.insert(a.id.clone(), a.store.clone());
    }

    let mut throttle = AdaptiveThrottle::new(job.opts.throttle.clone());
    // 单页行数按实测行体积自适应，避免一页渲染出上百 MB
    let mut sizer = PageSizer::new(job.opts.page_limit);
    let mut cursor: Option<String> = None;
    let mut seen: HashSet<[u8; 32]> = HashSet::new();
    let mut rows: usize = 0;
    let mut skipped: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut encoder: Option<ZstdEncoder> = if job.opts.compress_zstd {
        zstd::stream::write::Encoder::new(Vec::new(), 3).ok()
    } else {
        None
    };

    loop {
        match throttle.observe(&job.writer.snapshot()) {
            Level::Slowed => tracing::warn!(
                rate_bps = throttle.rate() as u64,
                "export throttled: audit write queue over watermark or items dropped"
            ),
            Level::Recovered => tracing::info!(
                rate_bps = throttle.rate() as u64,
                "export throttle recovered"
            ),
            Level::Steady => {}
        }

        let params = ListParams {
            cursor: cursor.clone(),
            limit: Some(sizer.limit()),
            ..job.list.clone()
        };
        // 导出不使用 total，跳过每分片 COUNT(*)（冷归档上是索引扫描）
        let (items, next, _, _) =
            match query_records_multi_opts(&job.active, &job.archives, &params, false).await {
                Ok(v) => v,
                Err(error) => {
                    tracing::error!(%error, "export query failed; aborting without end marker");
                    return;
                }
            };
        if items.is_empty() {
            break;
        }

        let mut buf = String::new();
        let mut rendered = 0usize;
        for item in &items {
            match render_one(&job, item, &stores, &mut seen).await {
                Ok(line) => {
                    buf.push_str(&line);
                    buf.push('\n');
                    rows += 1;
                    rendered += 1;
                }
                Err(skip) => {
                    *skipped.entry(skip.reason()).or_insert(0) += 1;
                }
            }
        }

        sizer.observe(buf.len(), rendered);

        if !buf.is_empty() {
            let chunk = encode_chunk(&mut encoder, buf.as_bytes());
            if !chunk.is_empty() {
                if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                    tracing::info!(rows, "export client disconnected; stopping");
                    return;
                }
            }
            let wait = throttle.consume(buf.len());
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
        }

        if tx.is_closed() {
            tracing::info!(rows, "export client disconnected; stopping");
            return;
        }
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }

    let skipped_total: usize = skipped.values().sum();
    let end = json!({
        "_ctrl": "end",
        "rows": rows,
        "skipped": skipped_total,
        "skipReasons": skipped,
        "throttledEvents": throttle.slowed_events(),
        "exportId": job.export_id,
        "elapsedMs": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    });
    let mut line = serde_json::to_vec(&end).unwrap_or_default();
    line.push(b'\n');
    let chunk = encode_chunk(&mut encoder, &line);
    if !chunk.is_empty() {
        let _ = tx.send(Ok(Bytes::from(chunk))).await;
    }
    if let Some(enc) = encoder {
        if let Ok(tail) = enc.finish() {
            if !tail.is_empty() {
                let _ = tx.send(Ok(Bytes::from(tail))).await;
            }
        }
    }
    tracing::info!(rows, skipped = skipped_total, "export finished");
}

/// 归一化 + 过滤单条记录，成功则返回一行 JSON（不含换行）。
async fn render_one(
    job: &Job,
    item: &Value,
    stores: &HashMap<String, Arc<AuditStore>>,
    seen: &mut HashSet<[u8; 32]>,
) -> Result<String, Skip> {
    let id = item
        .get("id")
        .and_then(Value::as_i64)
        .ok_or(Skip::Unparsable)?;
    let shard = item
        .get("shard")
        .and_then(Value::as_str)
        .unwrap_or("active");
    let store = stores.get(shard).ok_or(Skip::NoPayload)?;

    let payload = load_payload_from(store, id).await.ok_or(Skip::NoPayload)?;
    if payload.request.is_empty() && payload.response.is_empty() {
        return Err(Skip::NoPayload);
    }
    let request: Value = serde_json::from_str(&payload.request).map_err(|_| Skip::Unparsable)?;
    let response: Value = serde_json::from_str(&payload.response).map_err(|_| Skip::Unparsable)?;

    // ---- 质量过滤 ----
    if let Some(fr) = item.get("finishReason").and_then(Value::as_str) {
        // `length` 单独归类：被 max_tokens 截断的样本几乎必然不适合训练
        if fr == "length" {
            return Err(Skip::Truncated);
        }
        if !job.opts.finish_reasons.is_empty() && !job.opts.finish_reasons.iter().any(|x| x == fr) {
            return Err(Skip::FinishReason);
        }
    }
    let completion_tokens = item
        .get("completionTokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if completion_tokens < job.opts.min_tokens {
        return Err(Skip::TooShort);
    }
    // `max_tokens == 0` 表示不限制输出长度
    if job.opts.max_tokens > 0 && completion_tokens > job.opts.max_tokens {
        return Err(Skip::TooLongOutput);
    }

    // ---- 去重（按请求体指纹；滚动重叠窗口内同一记录可能以两个 shard 出现）----
    if job.opts.dedup {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(payload.request.as_bytes());
        let digest: [u8; 32] = hasher.finalize().into();
        if !seen.insert(digest) {
            return Err(Skip::Duplicate);
        }
    }

    // ---- 归一化 ----
    let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
    let adapted = adapt_with(
        kind,
        &request,
        &response,
        Options {
            reasoning: job.opts.reasoning,
            images: job.opts.images,
        },
    )?;
    let Adapted {
        mut messages,
        mut warnings,
        ctx_messages: adapted_ctx,
    } = adapted;
    // 纯工具轮次（没有任何自然语言目标）默认丢弃，可用 finish_reason 与
    // 下游策略决定是否需要；规范 §5 的默认值是 drop。
    let last_is_tool_only = messages.last().is_some_and(|m| {
        let no_text = m
            .get("content")
            .map(|c| c.is_null() || c.as_str().is_some_and(str::is_empty))
            .unwrap_or(true);
        let has_tools = m
            .get("tool_calls")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
        let no_reasoning = m
            .get("reasoning_content")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty);
        no_text && has_tools && no_reasoning
    });
    if last_is_tool_only {
        return Err(Skip::ToolOnly);
    }

    if kind != "chat.completions" && request.get("tools").is_some() {
        warnings.push("tools_hoisted_from_request".to_string());
    }

    let ctx_tokens = item
        .get("promptTokens")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| estimate_tokens(&messages));
    let ctx_messages = adapted_ctx.max(messages.len());
    let mut kept = messages.len();
    let mut truncated = false;

    // `max_context_tokens == 0` 表示不限制：默认路径不截断、不丢样本
    if job.opts.max_context_tokens > 0
        && (ctx_tokens > job.opts.max_context_tokens
            || estimate_tokens(&messages) > job.opts.max_context_tokens)
    {
        let Some(policy) = job.opts.truncate_policy else {
            return Err(Skip::TooLong);
        };
        let (trimmed, n) = truncate(messages, job.opts.max_context_tokens, policy);
        messages = trimmed;
        kept = n;
        truncated = true;
    }

    // 截断后判空：`complete_turns` 可能把保留段整段削光，只剩 system 或空。
    // 此时目标回复已经没了，当作 context_too_long 丢弃，避免空样本/半轮样本污染。
    if truncated && !messages.last().is_some_and(is_turn_end_assistant) {
        return Err(Skip::TooLong);
    }

    // ---- 组装 ----
    let mut obj = serde_json::Map::new();
    obj.insert("messages".into(), Value::Array(messages));
    // tools 统一提到行顶层（三族接口都尝试；形状统一为 OpenAI function-tool）
    if let Some(tools) = normalized_tools(&request, kind) {
        obj.insert("tools".into(), tools);
    }
    if job.opts.meta_inline {
        obj.insert("_meta".into(), item.clone());
        obj.insert(
            "_export".into(),
            json!({
                "truncated": truncated,
                "truncatePolicy": if truncated {
                    json!(match job.opts.truncate_policy {
                        Some(TruncatePolicy::KeepHeadTail) => "keep_head_tail",
                        Some(TruncatePolicy::KeepByBudget) => "keep_by_budget",
                        Some(TruncatePolicy::KeepLastTurns) | None => "keep_last_turns",
                    })
                } else {
                    Value::Null
                },
                "ctxMessages": ctx_messages,
                "ctxMessagesKept": kept,
                "ctxTokens": ctx_tokens,
                "images": item.get("imageCount").cloned().unwrap_or(json!(0)),
                "reasoning": match job.opts.reasoning {
                    ReasoningMode::Keep => "keep",
                    ReasoningMode::MergeContent => "merge_content",
                    ReasoningMode::Drop => "drop",
                },
                "imagesMode": match job.opts.images {
                    ImagesMode::Drop => "drop",
                    ImagesMode::Keep => "keep",
                },
                "warnings": warnings,
            }),
        );
    }
    serde_json::to_string(&Value::Object(obj)).map_err(|_| Skip::Unparsable)
}

/// assistant 结束一轮（有最终回复文本或 tool_calls）。
fn is_turn_end_assistant(m: &Value) -> bool {
    m.get("role").and_then(Value::as_str) == Some("assistant")
}

fn encode_chunk(enc: &mut Option<ZstdEncoder>, data: &[u8]) -> Vec<u8> {
    match enc {
        None => data.to_vec(),
        Some(e) => {
            if e.write_all(data).is_err() {
                return Vec::new();
            }
            if e.flush().is_err() {
                return Vec::new();
            }
            std::mem::take(e.get_mut())
        }
    }
}
