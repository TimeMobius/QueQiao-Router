//! 导出生产者：**专用线程 + 独立 `current_thread` runtime** 上的游标循环。
//!
//! 与主 runtime 之间只通过有界 `mpsc` 传递已序列化的字节：
//! - 分页查询（DB 读）与网络发送都在本线程**串行**完成，避免给 DB / IO 施加并发压力；
//! - **解压 + 解析 + 归一化 + 序列化**这段纯 CPU 工作交给内部 rayon 线程池并行，
//!   每个 `max_context_tokens` 相关的估算/截断/拼接也都在工作线程完成；
//! - 工作线程数有限（默认 `min(核数, 64)`，可用环境变量 `QQ_EXPORT_WORKERS` 覆盖），
//!   且导出本就跑在独立 std 线程 + 独立 runtime 上，不占用网关转发 worker，
//!   因此对主转发路径几乎无影响；
//! - 有界 channel 提供背压；客户端断开 → `send` 失败 → 循环立即退出；
//! - 每批正文开始前读一次审计写队列水位，按 [`AdaptiveThrottle`] 自适应降速。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Bytes;
use rayon::prelude::*;
use rayon::ThreadPool;
use serde_json::{json, Value};
use tokio::sync::mpsc::Sender;
use tokio::sync::OwnedSemaphorePermit;

use crate::db::records::{load_raw_payloads_from, RawPayload};
use crate::db::records_query::{query_records_multi_opts, ListParams, QueryMode, ShardInput};
use crate::db::store::AuditStore;
use crate::db::writer::AuditWriter;
use crate::handlers::export_api::adapter::{
    adapt_with, estimate_tokens, normalized_tools, truncate, Adapted, ImagesMode, Options,
    ReasoningMode, Skip, TruncatePolicy,
};
use crate::handlers::export_api::throttle::{
    AdaptiveThrottle, Level, PageSizer, ThrottleConfig, TARGET_PAGE_BYTES,
};

type ZstdEncoder = zstd::stream::write::Encoder<'static, Vec<u8>>;

/// 默认工作线程上限：既避免在多核机器上过度占用，又能让 CPU 不再成为瓶颈。
const DEFAULT_WORKER_CAP: usize = 64;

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
    /// 规范字段 `reasoning` 的 keep/drop 方式。
    pub reasoning: ReasoningMode,
    /// 图片处理方式。
    pub images: ImagesMode,
    pub compress_zstd: bool,
    pub page_limit: i64,
    /// 归一化并行工作线程数；`0` = 自动（min(核数, DEFAULT_WORKER_CAP)，可被环境变量覆盖）。
    pub workers: usize,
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

/// 解析最终工作线程数：显式传入优先，其次环境变量，最后 min(核数, 上限)。
fn resolve_workers(requested: usize) -> usize {
    if requested > 0 {
        return requested;
    }
    if let Some(n) = std::env::var("QQ_EXPORT_WORKERS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
    {
        return n;
    }
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .min(DEFAULT_WORKER_CAP)
        .max(1)
}

/// 单条记录的原始取数结果（尚未解压/解析）。
enum Fetched {
    /// 已取到压缩字节，待工作线程解压+解析+归一化。
    Rec(Box<FetchedRecord>),
    /// 取数阶段就确定的跳过原因（无 id / 无 payload 等）。
    Skip(Skip),
}

struct FetchedRecord {
    /// 该行来自列表查询的 item（含 finishReason / tokens / 用于 `_meta`）。
    meta: Value,
    raw: RawPayload,
}

/// 单条记录并行处理后的产物。
struct Outcome {
    /// 成功则为一整行 JSON（不含换行）。
    line: Option<String>,
    /// 失败则为跳过原因。
    skip: Option<Skip>,
    /// 若触达去重步骤，则携带请求指纹（用于串行阶段判定“首条保留”）。
    digest: Option<[u8; 32]>,
}

// 元数据页允许取满 limit；正文按输入体积和上批输出体积双重约束。
// 旧记录字节数可能缺失，另设行数上限；单条超预算时也必须前进。
const MAX_PAYLOAD_ROWS: i64 = 64;

fn batch_len(items: &[Value], sizer: &PageSizer) -> usize {
    let mut bytes = 0u64;
    let mut len = 0;
    for item in items.iter().take(sizer.limit() as usize) {
        let size = |k: &str| item.get(k).and_then(Value::as_u64).unwrap_or(0);
        bytes = bytes
            .saturating_add(size("requestBytes"))
            .saturating_add(size("responseBytes"));
        if len > 0 && bytes > TARGET_PAGE_BYTES as u64 {
            break;
        }
        len += 1;
    }
    len
}

async fn run(job: Job, tx: Sender<Result<Bytes, std::io::Error>>) {
    let started = Instant::now();
    let mut stores: HashMap<String, Arc<AuditStore>> = HashMap::new();
    stores.insert("active".to_string(), job.active.clone());
    for a in &job.archives {
        stores.insert(a.id.clone(), a.store.clone());
    }

    // 归一化并行线程池（独立于 tokio 与主 runtime；建失败则退化为串行）
    let workers = resolve_workers(job.opts.workers);
    let pool: Option<Arc<ThreadPool>> = match rayon::ThreadPoolBuilder::new()
        .num_threads(workers)
        .thread_name(|i| format!("qq-export-w{i}"))
        .build()
    {
        Ok(p) => {
            tracing::info!(workers, "export normalization pool ready");
            Some(Arc::new(p))
        }
        Err(error) => {
            tracing::warn!(%error, workers, "export pool build failed; running single-threaded");
            None
        }
    };

    let mut throttle = AdaptiveThrottle::new(job.opts.throttle.clone());
    let mut sizer = PageSizer::new(job.opts.page_limit.min(MAX_PAYLOAD_ROWS));
    let mut page = Vec::new();
    let mut offset = 0;
    let mut cursor: Option<String> = None;
    let mut seen: HashSet<[u8; 32]> = HashSet::new();
    let mut rows: usize = 0;
    let mut skipped: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut encoder: Option<ZstdEncoder> = if job.opts.compress_zstd {
        match ZstdEncoder::new(Vec::new(), 3) {
            Ok(enc) => Some(enc),
            Err(error) => {
                let _ = tx.send(Err(error)).await;
                return;
            }
        }
    } else {
        None
    };

    loop {
        if tx.is_closed() {
            return;
        }
        if offset == page.len() && !page.is_empty() && cursor.is_none() {
            break;
        }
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

        if offset == page.len() {
            // 先释放上页；只在本页所有正文批次发出后才推进游标。
            page.clear();
            let params = ListParams {
                cursor: cursor.take(),
                limit: Some(job.opts.page_limit),
                ..job.list.clone()
            };
            match query_records_multi_opts(&job.active, &job.archives, &params, QueryMode::Export)
                .await
            {
                Ok((items, next, _, _)) => {
                    if items.is_empty() {
                        break;
                    }
                    page = items;
                    cursor = next;
                    offset = 0;
                }
                Err(error) => {
                    tracing::error!(%error, "export query failed; aborting without end marker");
                    return;
                }
            }
        }
        if tx.is_closed() {
            return;
        }
        let n = batch_len(&page[offset..], &sizer);
        let items = &page[offset..offset + n];
        offset += n;

        // ── 阶段一：DB 读（串行批量读取）────────────────────────────────
        // 每个 shard 每批最多发起 ceil(行数/400) 次查询，而不是逐条 query_one；
        // 不并发读库，也不解压。工作线程只处理已取回的压缩字节。
        let mut fetched_slots: Vec<Option<Fetched>> = (0..items.len()).map(|_| None).collect();
        let mut ids_by_shard: HashMap<String, Vec<(usize, i64)>> = HashMap::new();
        for (index, item) in items.iter().enumerate() {
            let Some(id) = item.get("id").and_then(Value::as_i64) else {
                fetched_slots[index] = Some(Fetched::Skip(Skip::Unparsable));
                continue;
            };
            let shard = item
                .get("shard")
                .and_then(Value::as_str)
                .unwrap_or("active");
            if !stores.contains_key(shard) {
                fetched_slots[index] = Some(Fetched::Skip(Skip::NoPayload));
                continue;
            }
            ids_by_shard
                .entry(shard.to_string())
                .or_default()
                .push((index, id));
        }
        for (shard, indexed_ids) in ids_by_shard {
            let Some(store) = stores.get(&shard) else {
                continue;
            };
            let ids: Vec<i64> = indexed_ids.iter().map(|(_, id)| *id).collect();
            match load_raw_payloads_from(store, &ids).await {
                Ok(mut payloads) => {
                    // (shard, id) 在列表页唯一；移动正文，不复制大 BLOB。
                    for (index, id) in indexed_ids {
                        let fetched = match payloads.remove(&id) {
                            Some(raw) => Fetched::Rec(Box::new(FetchedRecord {
                                meta: items[index].clone(),
                                raw,
                            })),
                            None => Fetched::Skip(Skip::NoPayload),
                        };
                        fetched_slots[index] = Some(fetched);
                    }
                }
                Err(error) => {
                    // 查询失败不能伪装成整批正文缺失，否则客户端会把缺行的导出当成功。
                    tracing::error!(%error, shard, "export payload batch failed; aborting without end marker");
                    return;
                }
            }
        }
        let fetched: Vec<Fetched> = fetched_slots
            .into_iter()
            .map(|slot| slot.unwrap_or(Fetched::Skip(Skip::NoPayload)))
            .collect();

        // ── 阶段二：解压 + 归一化 + 序列化（并行，纯 CPU）───────────────
        let opts = &job.opts;
        let outcomes: Vec<Outcome> = match pool.as_deref() {
            Some(pool) => pool.install(|| {
                fetched
                    .par_iter()
                    .map(|f| process_fetched(opts, f))
                    .collect()
            }),
            None => fetched.iter().map(|f| process_fetched(opts, f)).collect(),
        };

        drop(fetched);

        // ── 阶段三：按原始顺序做去重判定 + 组装字节（串行）────────────
        let mut plain = Vec::new();
        let mut rendered_bytes = 0usize;
        let mut rendered = 0usize;
        for outcome in outcomes {
            // 去重：只有触达去重步骤的记录才带 digest；按取数顺序“首条保留”
            if let Some(digest) = outcome.digest {
                if !seen.insert(digest) {
                    *skipped.entry(Skip::Duplicate.reason()).or_insert(0) += 1;
                    continue;
                }
            }
            match (outcome.line, outcome.skip) {
                (Some(line), _) => {
                    let bytes = line.as_bytes();
                    if let Some(enc) = &mut encoder {
                        if let Err(error) = enc.write_all(bytes).and_then(|()| enc.write_all(b"\n"))
                        {
                            let _ = tx.send(Err(error)).await;
                            return;
                        }
                    } else {
                        plain.extend_from_slice(bytes);
                        plain.push(b'\n');
                    }
                    rendered_bytes += bytes.len() + 1;
                    rows += 1;
                    rendered += 1;
                }
                (None, Some(skip)) => {
                    *skipped.entry(skip.reason()).or_insert(0) += 1;
                }
                (None, None) => {}
            }
        }

        sizer.observe(rendered_bytes, rendered);

        if rendered_bytes != 0 {
            // 每批仍只 flush 一次，保持背压和单 zstd 帧；压缩时不再构建整批明文。
            let chunk = if let Some(enc) = &mut encoder {
                if let Err(error) = enc.flush() {
                    let _ = tx.send(Err(error)).await;
                    return;
                }
                std::mem::take(enc.get_mut())
            } else {
                plain
            };
            if !chunk.is_empty() {
                if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                    tracing::info!(rows, "export client disconnected; stopping");
                    return;
                }
            }
            let wait = throttle.consume(rendered_bytes);
            if !wait.is_zero() {
                tokio::select! {
                    _ = tx.closed() => return,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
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
    let tail = if let Some(mut enc) = encoder {
        match enc.write_all(&line).and_then(|()| enc.finish()) {
            Ok(tail) => tail,
            Err(error) => {
                let _ = tx.send(Err(error)).await;
                return;
            }
        }
    } else {
        line
    };
    if tx.send(Ok(Bytes::from(tail))).await.is_err() {
        return;
    }
    tracing::info!(rows, skipped = skipped_total, "export finished");
}

/// 工作线程侧：把一条原始记录解压、解析、过滤、归一化、序列化。
///
/// 注意：去重判定不在这里做（需要按取数顺序“首条保留”），这里只负责算出
/// 请求指纹 `digest` 交给串行阶段裁决。
fn process_fetched(opts: &JobOptions, fetched: &Fetched) -> Outcome {
    let rec = match fetched {
        Fetched::Skip(s) => {
            return Outcome {
                line: None,
                skip: Some(*s),
                digest: None,
            }
        }
        Fetched::Rec(rec) => rec.as_ref(),
    };

    let decode = |blob: &Option<Vec<u8>>| -> String {
        blob.as_ref()
            .and_then(|bytes| {
                crate::db::payload::decompress(&rec.raw.codec, rec.raw.dict_id.as_deref(), bytes)
            })
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .unwrap_or_default()
    };
    let request_s = decode(&rec.raw.request);
    let response_s = decode(&rec.raw.response);
    if request_s.is_empty() && response_s.is_empty() {
        return Outcome {
            line: None,
            skip: Some(Skip::NoPayload),
            digest: None,
        };
    }
    let request: Value = match serde_json::from_str(&request_s) {
        Ok(v) => v,
        Err(_) => {
            return Outcome {
                line: None,
                skip: Some(Skip::Unparsable),
                digest: None,
            }
        }
    };
    let response: Value = match serde_json::from_str(&response_s) {
        Ok(v) => v,
        Err(_) => {
            return Outcome {
                line: None,
                skip: Some(Skip::Unparsable),
                digest: None,
            }
        }
    };

    // ---- 质量过滤（在去重之前，与原实现顺序一致）----
    if let Some(fr) = rec.meta.get("finishReason").and_then(Value::as_str) {
        // `length` 单独归类：被 max_tokens 截断的样本几乎必然不适合训练
        if fr == "length" {
            return Outcome {
                line: None,
                skip: Some(Skip::Truncated),
                digest: None,
            };
        }
        if !opts.finish_reasons.is_empty() && !opts.finish_reasons.iter().any(|x| x == fr) {
            return Outcome {
                line: None,
                skip: Some(Skip::FinishReason),
                digest: None,
            };
        }
    }
    let completion_tokens = rec
        .meta
        .get("completionTokens")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if completion_tokens < opts.min_tokens {
        return Outcome {
            line: None,
            skip: Some(Skip::TooShort),
            digest: None,
        };
    }
    if opts.max_tokens > 0 && completion_tokens > opts.max_tokens {
        return Outcome {
            line: None,
            skip: Some(Skip::TooLongOutput),
            digest: None,
        };
    }

    // ---- 请求指纹（滚动重叠窗口内同一记录可能以两个 shard 出现）----
    let digest = if opts.dedup {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(request_s.as_bytes());
        Some(hasher.finalize().into())
    } else {
        None
    };

    match build_line(opts, &rec.meta, &request, &response) {
        Ok(line) => Outcome {
            line: Some(line),
            skip: None,
            digest,
        },
        Err(skip) => Outcome {
            line: None,
            skip: Some(skip),
            digest,
        },
    }
}

/// 归一化 + 截断 + 组装成一行 JSON（不含换行）。纯 CPU，无 IO。
fn build_line(
    opts: &JobOptions,
    item: &Value,
    request: &Value,
    response: &Value,
) -> Result<String, Skip> {
    // ---- 归一化 ----
    let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
    let adapted = adapt_with(
        kind,
        request,
        response,
        Options {
            reasoning: opts.reasoning,
            images: opts.images,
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
            .get("reasoning")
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
    if opts.max_context_tokens > 0
        && (ctx_tokens > opts.max_context_tokens
            || estimate_tokens(&messages) > opts.max_context_tokens)
    {
        let Some(policy) = opts.truncate_policy else {
            return Err(Skip::TooLong);
        };
        let (trimmed, n) = truncate(messages, opts.max_context_tokens, policy);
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
    if let Some(tools) = normalized_tools(request, kind) {
        obj.insert("tools".into(), tools);
    }
    if opts.meta_inline {
        obj.insert("_meta".into(), item.clone());
        obj.insert(
            "_export".into(),
            json!({
                "truncated": truncated,
                "truncatePolicy": if truncated {
                    json!(match opts.truncate_policy {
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
                "reasoning": match opts.reasoning {
                    ReasoningMode::Keep => "keep",
                    ReasoningMode::Drop => "drop",
                },
                "imagesMode": match opts.images {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::payload::compress;
    use crate::db::records::{load_raw_payload_from, Record};
    use crate::db::writer::{AuditItem, AuditPayload, AuditWriter, WriterConfig};
    use std::time::Duration;

    fn item(id: i64) -> AuditItem {
        // 模拟真实记录：大 prompt（多轮）+ 带 reasoning 与 tool_calls 的回复
        let request = format!(
            "{{\"model\":\"m\",\"messages\":[\
             {{\"role\":\"system\",\"content\":\"{sys}\"}},\
             {{\"role\":\"user\",\"content\":\"{u}\"}},\
             {{\"role\":\"assistant\",\"content\":\"{a}\",\"reasoning\":\"{r}\"}}]}}",
            sys = "s".repeat(4000),
            u = "u".repeat(90_000),
            a = "a".repeat(2000),
            r = "think ".repeat(2000),
        );
        let response =
            "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":\"done\"}}]}";
        let record = Record {
            time: "2026-10-23 00:00:00.000000".to_string(),
            time_ms: 1_792_700_000_000 + id,
            ip: "127.0.0.1".to_string(),
            method: Some("POST".to_string()),
            endpoint: Some("/v1/chat/completions".to_string()),
            model: "m".to_string(),
            r#type: "chat.completions".to_string(),
            backend: Some("b".to_string()),
            session_id: None,
            parent_session_id: None,
            request_id: Some(format!("bench-{id}")),
            session_affinity: None,
            user_agent: None,
            client_name: Some("bench".to_string()),
            client_version: None,
            api_key: None,
            status: Some(200),
            error: None,
            retry_count: None,
            finish_reason: Some("stop".to_string()),
            latency_ms: Some(1.0),
            ttft_ms: None,
            upstream_ms: None,
            stream_ms: None,
            completion_tokens: 100,
            prompt_tokens: 30_000,
            total_tokens: 30_100,
            tool: false,
            multimodal: false,
            request_bytes: request.len() as i64,
            response_bytes: response.len() as i64,
            prompt_bytes: 0,
            request_tail_bytes: 0,
            answer_bytes: 0,
            message_count: 3,
            system_count: 1,
            tool_count: 0,
            assistant_count: 1,
            tool_result_count: 0,
            image_count: 0,
            prompt: "p".repeat(200),
            request_tail: "t".repeat(200),
            answer: "done".to_string(),
            tool_names: String::new(),
        };
        AuditItem {
            record,
            payload: Some(AuditPayload {
                request: compress(request.as_bytes()),
                response: compress(response.as_bytes()),
                headers: compress(b"{}"),
            }),
        }
    }

    fn test_options(workers: usize) -> JobOptions {
        JobOptions {
            meta_inline: true,
            truncate_policy: Some(TruncatePolicy::KeepLastTurns),
            max_context_tokens: 160_000,
            finish_reasons: vec!["stop".to_string()],
            min_tokens: 8,
            max_tokens: 0,
            dedup: false,
            reasoning: ReasoningMode::Keep,
            images: ImagesMode::Drop,
            compress_zstd: false,
            page_limit: 500,
            workers,
            throttle: ThrottleConfig::default(),
        }
    }

    #[test]
    fn payload_batch_budget_and_progress() {
        let sizer = PageSizer::new(MAX_PAYLOAD_ROWS);
        let rows = [
            json!({"requestBytes": TARGET_PAGE_BYTES-1,"responseBytes":1}),
            json!({"requestBytes":1}),
            json!({"requestBytes":u64::MAX}),
        ];
        assert_eq!(batch_len(&rows, &sizer), 1);
        assert_eq!(batch_len(&rows[1..], &sizer), 1);
        assert_eq!(batch_len(&rows[2..], &sizer), 1);
        assert_eq!(batch_len(&vec![json!({}); 500], &sizer), 64);
        assert_eq!(batch_len(&[], &sizer), 0);
    }

    #[tokio::test]
    async fn export_batches_preserve_order_dedup_and_stream_end() {
        let path = std::env::temp_dir().join(format!(
            "qq-export-batches-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = AuditStore::open(&path, false, Duration::from_secs(5))
            .await
            .unwrap();
        let writer = AuditWriter::start(store.clone(), WriterConfig::default())
            .await
            .unwrap();
        for id in 0..9 {
            let mut row = item(id);
            // 避免基准用的连续重复字符被当作内嵌图片。
            row.payload.as_mut().unwrap().request = compress(
                json!({"messages":[{"role":"user","content":"hello world! ".repeat(4000)}]})
                    .to_string()
                    .as_bytes(),
            );
            // 每两条形成一个处理批次，所有请求体相同，跨页验证首条保留。
            row.record.request_bytes = 3 * 1024 * 1024;
            assert!(writer.enqueue(row).await);
        }
        writer.flush().await.unwrap();
        let job = |limit, dedup, compress_zstd| Job {
            active: store.clone(),
            archives: vec![],
            writer: writer.clone(),
            export_id: "batch-test".into(),
            list: ListParams {
                from: Some(1_792_700_000_000),
                to: Some(1_792_700_000_010),
                type_: Some("chat.completions,anthropic.messages,responses".into()),
                ..Default::default()
            },
            opts: JobOptions {
                page_limit: limit,
                compress_zstd,
                dedup,
                ..test_options(2)
            },
        };
        let mut baseline = None;
        for (limit, dedup, compressed) in [
            (1, false, false),
            (5, false, false),
            (5, false, true),
            (5, true, true),
        ] {
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let (_, bytes) = tokio::join!(run(job(limit, dedup, compressed), tx), async {
                let mut bytes = Vec::new();
                while let Some(b) = rx.recv().await {
                    bytes.extend_from_slice(&b.unwrap());
                    tokio::task::yield_now().await;
                }
                bytes
            });
            let plain = if compressed {
                zstd::decode_all(bytes.as_slice()).unwrap()
            } else {
                bytes
            };
            let mut lines: Vec<Value> = std::str::from_utf8(&plain)
                .unwrap()
                .lines()
                .map(|s| serde_json::from_str(s).unwrap())
                .collect();
            let end = lines.pop().unwrap();
            assert_eq!(end["_ctrl"], "end");
            assert_eq!(end["rows"], lines.len());
            assert_eq!(end["skipped"], if dedup { 8 } else { 0 });
            if !dedup {
                if let Some(expected) = &baseline {
                    assert_eq!(&lines, expected);
                } else {
                    baseline = Some(lines.clone());
                }
            }
            let ids: Vec<_> = lines
                .iter()
                .map(|m| m["_meta"]["id"].as_i64().unwrap())
                .collect();
            assert_eq!(
                ids,
                if dedup {
                    vec![9]
                } else {
                    (1..=9).rev().collect()
                }
            );
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let mut slow = job(5, false, true);
        slow.opts.throttle.base_bps = 1.0;
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(run(slow, tx), async move {
                assert!(rx.recv().await.is_some());
                drop(rx);
            });
        })
        .await
        .expect("disconnect must interrupt throttle sleep");
        drop((writer, store));
        let _ = std::fs::remove_file(path);
    }

    /// 用给定线程数把一批已取数的记录归一化，返回 (成功行, 行内容 sha 汇总, 耗时)。
    fn run_batch(recs: &[Fetched], workers: usize) -> (usize, u64, Duration) {
        let opts = test_options(workers);
        let pool = (workers > 1).then(|| {
            Arc::new(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(workers)
                    .build()
                    .unwrap(),
            )
        });
        let started = Instant::now();
        let outcomes: Vec<Outcome> = match pool.as_deref() {
            Some(p) => p.install(|| recs.par_iter().map(|f| process_fetched(&opts, f)).collect()),
            None => recs.iter().map(|f| process_fetched(&opts, f)).collect(),
        };
        let elapsed = started.elapsed();
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        let mut ok = 0usize;
        for o in &outcomes {
            if let Some(line) = &o.line {
                // 顺序与单线程一致（par_iter 保序），可逐字节比对
                h.update(line.as_bytes());
                h.update(b"\n");
                ok += 1;
            }
        }
        let digest = u64::from_le_bytes(h.finalize()[..8].try_into().unwrap());
        (ok, digest, elapsed)
    }

    /// 真实流水线：seed 一个临时库 → 串行 DB 读+解压+归一化，对比不同线程数的吞吐，
    /// 并校验“多线程产物与单线程逐字节一致”。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parallel_normalization_speedup_and_equivalence() {
        const N: i64 = 600;
        let path = std::env::temp_dir().join(format!(
            "qq-export-bench-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = AuditStore::open(&path, false, Duration::from_secs(30))
            .await
            .expect("open store");
        let writer = AuditWriter::start(
            store.clone(),
            WriterConfig {
                batch_size: 200,
                flush_interval: Duration::from_millis(5),
                queue_capacity: N as usize,
                enqueue_timeout: Duration::from_secs(60),
                max_attempts: 3,
            },
        )
        .await
        .expect("writer");
        for id in 0..N {
            assert!(writer.enqueue(item(id)).await);
        }
        writer.flush().await.expect("flush");

        // 取数（模拟导出阶段一：串行 DB 读），构造 Fetched
        let mut recs: Vec<Fetched> = Vec::new();
        for id in 0..N {
            let row = store
                .query_one(
                    "SELECT id FROM records WHERE id = ?",
                    vec![crate::db::engine::Value::Integer(id + 1)],
                )
                .await
                .expect("query");
            let rid = row.map(|r| r.get_i64(0).unwrap_or(0)).unwrap_or(0);
            let raw = load_raw_payload_from(&store, rid).await.expect("raw");
            let meta_row = store
                .query_one(
                    "SELECT type, promptTokens, completionTokens, finishReason, imageCount FROM records WHERE id = ?",
                    vec![crate::db::engine::Value::Integer(rid)],
                )
                .await
                .expect("meta");
            let meta = match meta_row {
                Some(r) => json!({
                    "id": rid,
                    "type": r.get_str(0).unwrap_or_default(),
                    "promptTokens": r.get_i64(1).unwrap_or(0),
                    "completionTokens": r.get_i64(2).unwrap_or(0),
                    "finishReason": r.get_opt_str(3).ok().flatten(),
                    "imageCount": r.get_i64(4).unwrap_or(0),
                }),
                None => json!({}),
            };
            recs.push(Fetched::Rec(Box::new(FetchedRecord { meta, raw })));
        }
        assert_eq!(recs.len(), N as usize);

        // 预热一次（JIT / 缓存），再计时
        let _ = run_batch(&recs, 1);
        let (ok1, d1, t1) = run_batch(&recs, 1);
        let _ = run_batch(&recs, 4);
        let (ok4, d4, t4) = run_batch(&recs, 4);
        let (ok8, d8, t8) = run_batch(&recs, 8);

        let r1 = N as f64 / t1.as_secs_f64();
        let r4 = N as f64 / t4.as_secs_f64();
        let r8 = N as f64 / t8.as_secs_f64();
        eprintln!(
            "rows={N} serial: {:.0} rows/s ({:?}) | 4w: {:.0} rows/s ({:?}) x{:.1} | 8w: {:.0} rows/s ({:?}) x{:.1}",
            r1, t1, r4, t4, r4 / r1, r8, t8, r8 / r1
        );
        // 一致性：多线程产物必须与单线程逐字节一致
        assert_eq!(ok1, ok4);
        assert_eq!(ok1, ok8);
        assert_eq!(d1, d4, "4 线程产物与单线程不一致");
        assert_eq!(d1, d8, "8 线程产物与单线程不一致");
        // 速度：多核环境应明显更快（保守断言 >1.3x，避免 CI 单核机器抖动）
        if std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            >= 4
        {
            assert!(r4 > r1 * 1.3, "4 线程未提速：{r1:.0} -> {r4:.0} rows/s");
        }
    }
}
