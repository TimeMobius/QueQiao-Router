//! 审计数据导出接口：`GET /dashboard/api/records/export`
//!
//! 规范见 [`docs/AUDIT_EXPORT.md`]。
//!
//! 实现要点（按规范）：
//! - 筛选参数与 `/api/records` **共用 `build_filters`**，语义由构造保证一致；
//! - 输出固定为 `messages` + 行内 `_meta`（= 列表接口的 item 对象）+ `_export`；
//! - 生产者跑在**专用线程 + 独立 runtime**，与主 runtime 只通过有界 channel 通信；
//! - 每页开始前读审计写队列水位，自适应降速（见 `throttle`）；
//! - 流末尾必有 `{"_ctrl":"end",...}`，客户端据此判断完整性。

mod adapter;
mod producer;
mod throttle;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use once_cell::sync::Lazy;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{mpsc, Semaphore};
use tokio_stream::wrappers::ReceiverStream;

use crate::db::records_query::{split_multi, ListParams, ShardInput};
use crate::db::store::AuditStore;
use crate::handlers::export_api::adapter::{ImagesMode, ReasoningMode, TruncatePolicy};
use crate::handlers::export_api::producer::{spawn, Job, JobOptions};
use crate::handlers::export_api::throttle::ThrottleConfig;
use crate::state::app_state::AppState;

/// 允许导出的 `type`（其余接口族不产生可训练文本）。
const ALLOWED_TYPES: &[&str] = &[
    "chat.completions",
    "anthropic.messages",
    "responses",
    "text_completion",
];
/// 单次导出的最大时间跨度。
const MAX_SPAN_MS: i64 = 90 * 24 * 3600 * 1000;
/// 默认只允许导出 2 小时以前的数据（避开热区与迟到写入）。
const RECENT_GUARD_MS: i64 = 2 * 3600 * 1000;
const MAX_LIMIT: i64 = 500;
const DEFAULT_LIMIT: i64 = 500;
const DEFAULT_FINISH_REASONS: &str = "stop,tool_calls,end_turn,tool_use";
/// 默认下限：滤掉几乎没有内容的回复（agent 流量里短回复很常见，故取低值）。
const DEFAULT_MIN_TOKENS: i64 = 8;
const CHANNEL_PAGES: usize = 4;

/// 单并发：同一时刻只允许一个导出在跑。
static EXPORT_SLOT: Lazy<Arc<Semaphore>> = Lazy::new(|| Arc::new(Semaphore::new(1)));
static EXPORT_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Default, Deserialize)]
pub struct ExportParams {
    /// 必填，逗号分隔或方括号包裹，逐段白名单校验。
    #[serde(rename = "type")]
    pub kinds: Option<String>,
    pub from: Option<i64>,
    pub to: Option<i64>,

    // —— 与 /api/records 同名的筛选参数 ——
    pub model: Option<String>,
    pub status: Option<String>,
    pub backend: Option<String>,
    pub ip: Option<String>,
    pub client: Option<String>,
    pub apikey: Option<String>,
    pub q: Option<String>,
    pub errors: Option<String>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub request_id: Option<String>,

    // —— 导出专属 ——
    pub meta: Option<String>,
    pub limit: Option<i64>,
    pub truncate: Option<String>,
    pub max_context_tokens: Option<i64>,
    pub finish_reason: Option<String>,
    pub min_tokens: Option<i64>,
    pub max_tokens: Option<i64>,
    pub dedup: Option<String>,
    pub images: Option<String>,
    pub reasoning: Option<String>,
    pub compress: Option<String>,
    pub allow_recent: Option<String>,
    pub download: Option<String>,
}

fn err(status: StatusCode, code: &str, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": message.into()}})),
    )
        .into_response()
}

/// token 相关阈值的归一化结果；`0` 一律表示**不限制**。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TokenLimits {
    /// 输入侧（含历史）预算；0 = 不限制，不触发截断。
    pub max_context_tokens: i64,
    /// 本次生成回复的下限。
    pub min_tokens: i64,
    /// 本次生成回复的上限；0 = 不限制。
    pub max_tokens: i64,
}

impl TokenLimits {
    pub(crate) fn from_params(p: &ExportParams) -> Self {
        Self {
            max_context_tokens: p.max_context_tokens.unwrap_or(0).max(0),
            min_tokens: p.min_tokens.unwrap_or(DEFAULT_MIN_TOKENS).max(0),
            max_tokens: p.max_tokens.unwrap_or(0).max(0),
        }
    }
}

fn flag(v: Option<&String>, default: bool) -> bool {
    match v.map(|s| s.trim()) {
        Some("1") | Some("true") => true,
        Some("0") | Some("false") => false,
        _ => default,
    }
}

struct Prepared {
    job: Job,
    zstd: bool,
    download: bool,
    export_id: String,
}

pub async fn export_records(
    State(app): State<Arc<AppState>>,
    Query(p): Query<ExportParams>,
) -> Response {
    let prepared = match prepare(&app, p).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    // 单并发名额；拿到之前不能开始任何查询
    let permit = match EXPORT_SLOT.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            return err(
                StatusCode::CONFLICT,
                "export_in_progress",
                "another export is running; retry later",
            )
        }
    };

    let (tx, rx) = mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(CHANNEL_PAGES);
    let Prepared {
        job,
        zstd,
        download,
        export_id,
    } = prepared;
    let id_for_header = export_id.clone();
    if let Err(error) = spawn(job, tx, permit) {
        return err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "spawn_failed",
            format!("cannot start export worker: {error}"),
        );
    }

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            if zstd {
                HeaderValue::from_static("application/zstd")
            } else {
                HeaderValue::from_static("application/x-ndjson; charset=utf-8")
            },
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))
        .header("x-accel-buffering", HeaderValue::from_static("no"))
        .header("x-export-version", HeaderValue::from_static("1"))
        .header(
            "x-export-id",
            HeaderValue::from_str(&id_for_header).unwrap_or(HeaderValue::from_static("-")),
        );
    if download {
        let name = format!(
            "sft-{id_for_header}.jsonl{}",
            if zstd { ".zst" } else { "" }
        );
        if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{name}\"")) {
            builder = builder.header(header::CONTENT_DISPOSITION, v);
        }
    }

    match builder.body(Body::from_stream(ReceiverStream::new(rx))) {
        Ok(resp) => resp,
        Err(_) => err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "response_build_failed",
            "cannot build streaming response",
        ),
    }
}

async fn prepare(app: &Arc<AppState>, p: ExportParams) -> Result<Prepared, Response> {
    // ---- type ----
    let Some(raw_types) = p.kinds.as_deref() else {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_type",
            format!("`type` is required; allowed: {}", ALLOWED_TYPES.join(", ")),
        ));
    };
    let kinds: Vec<String> = split_multi(raw_types)
        .into_iter()
        .map(str::to_string)
        .collect();
    if kinds.is_empty() {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_type",
            "`type` must not be empty",
        ));
    }
    if let Some(bad) = kinds.iter().find(|k| !ALLOWED_TYPES.contains(&k.as_str())) {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_type",
            format!(
                "unsupported type: {bad}; allowed: {}",
                ALLOWED_TYPES.join(", ")
            ),
        ));
    }

    // ---- 时间窗 ----
    let (Some(from), Some(to)) = (p.from, p.to) else {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_range",
            "`from` and `to` are required for export (unbounded export is refused)",
        ));
    };
    if from >= to {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_range",
            "`from` must be less than `to`",
        ));
    }
    if to - from > MAX_SPAN_MS {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_range",
            format!("range too wide; max {} days", MAX_SPAN_MS / 86_400_000),
        ));
    }
    let now_ms = chrono::Utc::now().timestamp_millis();
    if to > now_ms - RECENT_GUARD_MS && !flag(p.allow_recent.as_ref(), false) {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_range",
            "`to` must be at least 2h in the past (hot区保护); pass allow_recent=1 to override",
        ));
    }

    // ---- limit ----
    let limit = p.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(err(
            StatusCode::BAD_REQUEST,
            "invalid_limit",
            format!("`limit` must be within 1..={MAX_LIMIT}"),
        ));
    }

    // ---- status 多值校验（与 list_records 同一规则）----
    if let Some(raw) = p.status.as_deref() {
        if split_multi(raw).iter().any(|s| s.parse::<i64>().is_err()) {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_status",
                "`status` must be comma-separated integers",
            ));
        }
    }

    // ---- 枚举参数 ----
    let meta_inline = match p.meta.as_deref() {
        None | Some("inline") => true,
        Some("none") => false,
        Some(other) => {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_param",
                format!("`meta` must be inline|none, got {other}"),
            ))
        }
    };
    // None = drop（整条跳过）；其余走具体策略，且保证结果仍是完整轮次
    let truncate_policy = match p.truncate.as_deref() {
        None | Some("keep_last_turns") => Some(TruncatePolicy::KeepLastTurns),
        Some("keep_head_tail") => Some(TruncatePolicy::KeepHeadTail),
        Some("drop") => None,
        Some(other) => {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_param",
                format!("`truncate` must be keep_last_turns|keep_head_tail|drop, got {other}"),
            ))
        }
    };
    let images_mode = match p.images.as_deref() {
        // 默认 drop（整轮丢弃含图片的轮次，避免训练侧出现多模态脏数据）
        None | Some("drop") => ImagesMode::Drop,
        Some("keep") | Some("keep_url") => ImagesMode::Keep,
        Some(other) => {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_param",
                format!("`images` must be drop|keep, got {other}"),
            ))
        }
    };
    let reasoning_mode = match p.reasoning.as_deref() {
        // 默认 keep：思考留在 reasoning_content，不污染 content
        None | Some("keep") => ReasoningMode::Keep,
        Some("merge") | Some("merge_content") => ReasoningMode::MergeContent,
        Some("drop") => ReasoningMode::Drop,
        Some(other) => {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_param",
                format!("`reasoning` must be keep|merge_content|drop, got {other}"),
            ))
        }
    };
    let dedup = match p.dedup.as_deref() {
        None | Some("prompt_sha256") => true,
        Some("none") => false,
        Some(other) => {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_param",
                format!("`dedup` must be prompt_sha256|none, got {other}"),
            ))
        }
    };
    let compress_zstd = match p.compress.as_deref() {
        None | Some("none") => false,
        Some("zstd") => true,
        Some(other) => {
            return Err(err(
                StatusCode::BAD_REQUEST,
                "invalid_param",
                format!("`compress` must be none|zstd, got {other}"),
            ))
        }
    };
    let finish_reasons: Vec<String> =
        split_multi(p.finish_reason.as_deref().unwrap_or(DEFAULT_FINISH_REASONS))
            .into_iter()
            .map(str::to_string)
            .collect();
    // 导出默认不截断、不设输出上限：静默丢样本或静默截断比多占空间危险得多，
    // 需要时由调用方显式收紧（0 = 不限制）。
    let TokenLimits {
        max_context_tokens,
        min_tokens,
        max_tokens,
    } = TokenLimits::from_params(&p);

    // ---- 前置依赖：没有正文就没法导出 ----
    {
        let cfg = app.config_manager.get_config_guard().await;
        if !cfg.audit_log.stores_raw_data() {
            return Err(err(
                StatusCode::CONFLICT,
                "no_raw_data",
                "audit_log.raw_data is disabled; payloads are empty and nothing can be exported",
            ));
        }
    }

    // ---- 分片快照（一次解析，全程固定）----
    let Some(active) = app.active_db().await else {
        return Err(err(
            StatusCode::SERVICE_UNAVAILABLE,
            "audit_db_unavailable",
            "audit database is not attached",
        ));
    };
    let candidates = app.archive_registry.candidates(Some(from), Some(to)).await;
    let active_store = open_export_store(&crate::db::resolve_db_path(), &active).await;
    let mut archives: Vec<ShardInput> = Vec::with_capacity(candidates.len());
    for c in &candidates {
        let store = open_export_store(&c.path, &c.store).await;
        archives.push(ShardInput {
            id: c.id.clone(),
            store,
        });
    }

    let list = ListParams {
        from: Some(from),
        to: Some(to),
        type_: Some(kinds.join(",")),
        model: p.model.clone(),
        status: p.status.clone(),
        backend: p.backend.clone(),
        ip: p.ip.clone(),
        client: p.client.clone(),
        apikey: p.apikey.clone(),
        q: p.q.clone(),
        errors: p.errors.clone(),
        session_id: p.session_id.clone(),
        parent_session_id: p.parent_session_id.clone(),
        request_id: p.request_id.clone(),
        cursor: None,
        limit: Some(limit),
    };

    let export_id = format!(
        "exp-{}-{:04x}",
        chrono::Local::now().format("%Y%m%d%H%M%S"),
        EXPORT_SEQ.fetch_add(1, Ordering::Relaxed) & 0xffff
    );

    Ok(Prepared {
        job: Job {
            active: active_store,
            archives,
            list,
            opts: JobOptions {
                meta_inline,
                truncate_policy,
                max_context_tokens,
                finish_reasons,
                min_tokens,
                max_tokens,
                dedup,
                reasoning: reasoning_mode,
                images: images_mode,
                compress_zstd,
                page_limit: limit,
                throttle: ThrottleConfig::default(),
            },
            writer: app.audit_writer.clone(),
            export_id: export_id.clone(),
        },
        zstd: compress_zstd,
        download: flag(p.download.as_ref(), true),
        export_id,
    })
}

/// 为导出打开**独立的只读连接池**（不与 dashboard 共用 reader permit）。
/// 失败时退回注册表里的只读分片句柄，保证导出仍可用。
async fn open_export_store(path: &std::path::Path, fallback: &Arc<AuditStore>) -> Arc<AuditStore> {
    match AuditStore::open(path, true, Duration::from_secs(5)).await {
        Ok(store) => store,
        Err(error) => {
            tracing::warn!(
                path = %path.display(),
                %error,
                "export: independent read-only pool unavailable; reusing registry handle"
            );
            fallback.clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(qs: &str) -> ExportParams {
        let uri: axum::http::Uri = format!("/export?{qs}").parse().expect("valid uri");
        Query::<ExportParams>::try_from_uri(&uri)
            .expect("query params should deserialize")
            .0
    }

    #[test]
    fn params_deserialize_all_filters() {
        let p = parse(
            "type=chat.completions,responses&from=1&to=2&model=DeepSeek&status=200,429\
             &client=Codex&session_id=abc&request_id=r1&q=hello&meta=none&limit=100\
             &truncate=drop&dedup=none&images=keep&reasoning=merge&compress=zstd&download=0",
        );
        assert_eq!(p.kinds.as_deref(), Some("chat.completions,responses"));
        assert_eq!(p.status.as_deref(), Some("200,429"));
        assert_eq!(p.limit, Some(100));
        assert_eq!(p.meta.as_deref(), Some("none"));
        assert_eq!(p.compress.as_deref(), Some("zstd"));
    }

    #[test]
    fn flag_parsing() {
        let s = |v: &str| Some(v.to_string());
        assert!(flag(s("1").as_ref(), false));
        assert!(flag(s("true").as_ref(), false));
        assert!(!flag(s("0").as_ref(), true));
        assert!(flag(None, true));
    }

    #[test]
    fn token_limits_default_to_unlimited_except_min() {
        let l = TokenLimits::from_params(&parse("type=chat.completions"));
        assert_eq!(l.max_context_tokens, 0, "默认不限制上下文（不截断）");
        assert_eq!(l.max_tokens, 0, "默认不限制输出长度");
        assert_eq!(l.min_tokens, 8, "默认只滤掉几乎没有内容的回复");
    }

    #[test]
    fn token_limits_clamp_negative_and_pass_through_explicit() {
        let l = TokenLimits::from_params(&parse(
            "type=chat.completions&max_context_tokens=-5&min_tokens=-1&max_tokens=-9",
        ));
        assert_eq!(
            l,
            TokenLimits {
                max_context_tokens: 0,
                min_tokens: 0,
                max_tokens: 0
            }
        );

        let l = TokenLimits::from_params(&parse(
            "type=chat.completions&max_context_tokens=8192&min_tokens=32&max_tokens=4096",
        ));
        assert_eq!(
            l,
            TokenLimits {
                max_context_tokens: 8192,
                min_tokens: 32,
                max_tokens: 4096
            }
        );
    }

    #[test]
    fn split_multi_accepts_brackets() {
        let v = split_multi("[chat.completions,anthropic.messages]");
        assert_eq!(v, vec!["chat.completions", "anthropic.messages"]);
    }
}
