//! records 检索的 SQL/查询引擎：列清单、过滤 DSL、跨分片查询与详情/分面查询。
//!

use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value as JsonValue};
use std::sync::Arc;

use crate::db::archive::ACTIVE_SHARD;
use crate::db::engine::{DbError, Row, Value};
use crate::db::store::AuditStore;

#[derive(Debug, Default, Clone, Deserialize)]
pub struct ListParams {
    pub from: Option<i64>,
    pub to: Option<i64>,
    #[serde(rename = "type")]
    pub type_: Option<String>,
    pub model: Option<String>,
    /// HTTP 状态码。支持逗号分隔多值（如 `200,429`），每段解析为 i64；
    /// HTTP 入口对非法段先行校验返回 400，这里的解析对非法段宽容跳过。
    pub status: Option<String>,
    pub backend: Option<String>,
    pub ip: Option<String>,
    pub client: Option<String>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub request_id: Option<String>,
    pub apikey: Option<String>,
    pub q: Option<String>,
    pub errors: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CursorKey {
    pub(crate) time_ms: i64,
    pub(crate) id: i64,
    pub(crate) shard: Option<String>,
}

pub(crate) fn parse_cursor(s: &str) -> Option<CursorKey> {
    let mut parts = s.split(':');
    let time_ms = parts.next()?.parse::<i64>().ok()?;
    let id = parts.next()?.parse::<i64>().ok()?;
    match parts.next() {
        None => Some(CursorKey {
            time_ms,
            id,
            shard: None,
        }),
        Some(shard) => {
            if shard.is_empty() || parts.next().is_some() {
                return None;
            }
            Some(CursorKey {
                time_ms,
                id,
                shard: Some(shard.to_string()),
            })
        }
    }
}

pub(crate) fn format_cursor(time_ms: i64, id: i64, shard: Option<&str>) -> String {
    match shard {
        Some(s) => format!("{time_ms}:{id}:{s}"),
        None => format!("{time_ms}:{id}"),
    }
}

pub(crate) fn text(row: &Row, name: &str) -> Option<String> {
    row.get_opt_string_by_name(name).ok().flatten()
}

pub(crate) fn int(row: &Row, name: &str) -> Option<i64> {
    row.get_opt_i64_by_name(name).ok().flatten()
}

fn real(row: &Row, name: &str) -> Option<f64> {
    row.get_opt_f64_by_name(name).ok().flatten()
}

fn flag(row: &Row, name: &str) -> bool {
    int(row, name).unwrap_or(0) != 0
}

fn preview(row: &Row) -> Option<String> {
    let raw = text(row, "PromptPreview")?;
    let mut chars = raw.chars();
    let head: String = chars.by_ref().take(200).collect();
    if chars.next().is_some() {
        Some(format!("{head}…"))
    } else {
        Some(head)
    }
}

fn tokens(row: &Row) -> (i64, i64, i64) {
    let prompt = int(row, "PromptTokens").unwrap_or(0);
    let completion = int(row, "CompletionTokens").unwrap_or(0);
    let mut total = int(row, "TotalTokens").unwrap_or(0);
    if total == 0 {
        total = prompt + completion;
    }
    (prompt, completion, total)
}

pub(crate) fn row_to_item(row: &Row) -> JsonValue {
    let (prompt_tokens, completion_tokens, total_tokens) = tokens(row);
    json!({
        "id": int(row, "id").unwrap_or(0),
        "time": text(row, "Time"),
        "timeMs": int(row, "TimeMs"),
        "type": text(row, "Type"),
        "model": text(row, "Model"),
        "status": int(row, "Status"),
        "backend": text(row, "Backend"),
        "ip": text(row, "IP"),
        "method": text(row, "Method"),
        "endpoint": text(row, "Endpoint"),
        "sessionId": text(row, "SessionId"),
        "parentSessionId": text(row, "ParentSessionId"),
        "requestId": text(row, "RequestId"),
        "clientName": text(row, "ClientName"),
        "clientVersion": text(row, "ClientVersion"),
        "userAgent": text(row, "UserAgent"),
        "latencyMs": real(row, "LatencyMs"),
        "ttftMs": real(row, "TtftMs"),
        "upstreamMs": real(row, "UpstreamMs"),
        "streamMs": real(row, "StreamMs"),
        "promptTokens": prompt_tokens,
        "completionTokens": completion_tokens,
        "totalTokens": total_tokens,
        "messageCount": int(row, "MessageCount"),
        "systemCount": int(row, "SystemCount"),
        "toolCount": int(row, "ToolCount"),
        "assistantCount": int(row, "AssistantCount"),
        "toolResultCount": int(row, "ToolResultCount"),
        "imageCount": int(row, "ImageCount"),
        "tool": flag(row, "Tool"),
        "multimodal": flag(row, "Multimodal"),
        "requestBytes": int(row, "RequestBytes"),
        "responseBytes": int(row, "ResponseBytes"),
        "finishReason": text(row, "FinishReason"),
        "error": text(row, "Error"),
        "retryCount": int(row, "RetryCount"),
        "promptPreview": preview(row),
    })
}

const LIST_COLS: &str = "id, Time, TimeMs, Type, Model, Status, Backend, IP, Method, Endpoint, \
    SessionId, ParentSessionId, RequestId, ClientName, ClientVersion, UserAgent, \
    LatencyMs, TtftMs, UpstreamMs, StreamMs, PromptTokens, CompletionTokens, TotalTokens, \
    MessageCount, SystemCount, ToolCount, AssistantCount, ToolResultCount, ImageCount, \
    Tool, Multimodal, RequestBytes, ResponseBytes, FinishReason, Error, RetryCount, \
    substr(Prompt,1,201) AS PromptPreview";

const DETAIL_COLS: &str = "id, Time, TimeMs, Type, Model, Status, Backend, IP, Method, Endpoint, \
    SessionId, ParentSessionId, RequestId, ClientName, ClientVersion, UserAgent, \
    LatencyMs, TtftMs, UpstreamMs, StreamMs, PromptTokens, CompletionTokens, TotalTokens, \
    MessageCount, SystemCount, ToolCount, AssistantCount, ToolResultCount, ImageCount, \
    Tool, Multimodal, RequestBytes, ResponseBytes, FinishReason, Error, RetryCount, \
    Prompt, RequestTail, Answer, ToolNames, ApiKey";

const COUNT_CAP: i64 = 10_000;

fn like_contains(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('%');
    for ch in value.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('%');
    out
}

/// Build a Tantivy query with FTS5-compatible AND semantics.
///
/// FTS5 joins bare terms with AND; Tantivy's default is OR. Terms stay bare
/// (quoting a multi-char term turns it into a phrase, which the ngram tokenizer
/// does not treat as a substring); special characters are backslash-escaped.
fn fts_query(value: &str) -> String {
    let terms: Vec<String> = value
        .split_whitespace()
        .filter(|term| !term.is_empty())
        .map(escape_fts_term)
        .collect();
    if terms.is_empty() {
        return String::new();
    }
    terms.join(" AND ")
}

fn escape_fts_term(term: &str) -> String {
    let mut out = String::with_capacity(term.len());
    for ch in term.chars() {
        if matches!(
            ch,
            '+' | '-'
                | '&'
                | '|'
                | '!'
                | '('
                | ')'
                | '{'
                | '}'
                | '['
                | ']'
                | '^'
                | '"'
                | '~'
                | '*'
                | '?'
                | ':'
                | '\\'
                | '/'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Upper bound for a prefix scan: appending the largest code point sorts after every
/// string that starts with `value`, so `col >= value AND col < bound` is a half-open
/// range a B-tree can seek, unlike `LIKE 'value%'` on a BINARY column.
fn prefix_upper(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 4);
    out.push_str(value);
    out.push('\u{10FFFF}');
    out
}

/// 多值分隔符：逗号。同时容忍成对的外层方括号（如 `[a,b]`），
/// 方便调用方按「列表」的直觉书写；方括号是单字节 ASCII，剥离安全。
const MULTI_SEP: char = ',';

/// 单字段多值上限：超出部分静默截断（与 `limit` 的 clamp 风格一致），
/// 防止占位符数量与 OR 项数无界增长。
pub(crate) const MAX_MULTI_VALUES: usize = 50;

/// 拆分逗号分隔的多值参数：剥离可选的成对外层方括号、逐段 trim、
/// 跳过空段、超过 [`MAX_MULTI_VALUES`] 截断。
///
/// 值为空 / 全空白 / 全空段时返回空向量，调用方按「未提供」处理。
/// 单值（无逗号、无方括号）返回单元素向量，生成的 SQL 与多值改造前完全一致。
pub(crate) fn split_multi(value: &str) -> Vec<&str> {
    let mut v = value.trim();
    if v.len() >= 2 && v.starts_with('[') && v.ends_with(']') {
        v = v[1..v.len() - 1].trim();
    }
    v.split(MULTI_SEP)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .take(MAX_MULTI_VALUES)
        .collect()
}

/// 精确匹配（等值）：单值保持 `= ?` 形态；多值生成 `IN (?, …)`。
fn push_exact(sql: &mut String, binds: &mut Vec<Value>, column: &str, value: Option<&String>) {
    let Some(values) = value.map(|v| split_multi(v)).filter(|v| !v.is_empty()) else {
        return;
    };
    if values.len() == 1 {
        sql.push_str(&format!(" AND {column} = ?"));
        binds.push(Value::Text(values[0].to_string()));
        return;
    }
    sql.push_str(&format!(" AND {column} IN ("));
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push('?');
        binds.push(Value::Text(v.to_string()));
    }
    sql.push(')');
}

/// 大小写不敏感前缀匹配（半开范围谓词）：单值保持既有形态；
/// 多值生成多个范围谓词的 OR，整体加括号避免泄漏到相邻 AND。
fn push_prefix_nocase(
    sql: &mut String,
    binds: &mut Vec<Value>,
    column: &str,
    value: Option<&String>,
) {
    let Some(values) = value.map(|v| split_multi(v)).filter(|v| !v.is_empty()) else {
        return;
    };
    let push_one = |sql: &mut String, binds: &mut Vec<Value>, v: &str| {
        sql.push_str(&format!(
            "{column} COLLATE NOCASE >= ? AND {column} COLLATE NOCASE < ?"
        ));
        binds.push(Value::Text(v.to_string()));
        binds.push(Value::Text(prefix_upper(v)));
    };
    if values.len() == 1 {
        sql.push_str(" AND ");
        push_one(sql, binds, values[0]);
        return;
    }
    sql.push_str(" AND (");
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            sql.push_str(" OR ");
        }
        push_one(sql, binds, v);
    }
    sql.push(')');
}

/// 子串匹配（LIKE）：单值保持既有形态；多值生成多个 LIKE 的 OR，整体加括号。
fn push_substring(sql: &mut String, binds: &mut Vec<Value>, column: &str, value: Option<&String>) {
    let Some(values) = value.map(|v| split_multi(v)).filter(|v| !v.is_empty()) else {
        return;
    };
    if values.len() == 1 {
        sql.push_str(&format!(" AND {column} LIKE ? ESCAPE '\\'"));
        binds.push(Value::Text(like_contains(values[0])));
        return;
    }
    sql.push_str(" AND (");
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            sql.push_str(" OR ");
        }
        sql.push_str(&format!("{column} LIKE ? ESCAPE '\\'"));
        binds.push(Value::Text(like_contains(v)));
    }
    sql.push(')');
}

/// client 子串匹配：同时命中 ClientName 或 UserAgent；多值按组 OR。
fn push_client(sql: &mut String, binds: &mut Vec<Value>, value: Option<&String>) {
    let Some(values) = value.map(|v| split_multi(v)).filter(|v| !v.is_empty()) else {
        return;
    };
    let push_one = |sql: &mut String, binds: &mut Vec<Value>, v: &str| {
        let pat = like_contains(v);
        sql.push_str("(ClientName LIKE ? ESCAPE '\\' OR UserAgent LIKE ? ESCAPE '\\')");
        binds.push(Value::Text(pat.clone()));
        binds.push(Value::Text(pat));
    };
    if values.len() == 1 {
        sql.push_str(" AND ");
        push_one(sql, binds, values[0]);
        return;
    }
    sql.push_str(" AND (");
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            sql.push_str(" OR ");
        }
        push_one(sql, binds, v);
    }
    sql.push(')');
}

/// 解析 status 的多值列表：逐段 parse 为 i64，非法段跳过。
/// HTTP 入口已对非法段先行返回 400；内部调用方（analysis/metrics）恒为合法值。
fn status_values(raw: &str) -> Vec<i64> {
    split_multi(raw)
        .into_iter()
        .filter_map(|s| s.parse::<i64>().ok())
        .collect()
}

pub(crate) fn build_filters(p: &ListParams) -> (String, Vec<Value>) {
    filters_for(p, QueryMode::List)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryMode {
    List,
    Export,
    OrderedList,
}

fn filters_for(p: &ListParams, mode: QueryMode) -> (String, Vec<Value>) {
    let mut sql = String::from(" WHERE 1=1");
    let mut binds: Vec<Value> = Vec::new();

    if let Some(v) = p.from {
        sql.push_str(" AND TimeMs >= ?");
        binds.push(Value::Integer(v));
    }
    if let Some(v) = p.to {
        sql.push_str(" AND TimeMs <= ?");
        binds.push(Value::Integer(v));
    }
    if let Some(v) = p.type_.as_ref() {
        // 多值 IN 若走 (Type, TimeMs)，Turso 会按类型扫描再排序。
        // 一元 + 让 Type 只作过滤（此列与绑定值均为文本），优先按时间索引
        // 顺序读取；不硬绑索引名，保留全文检索和单类型的原计划。
        let prefer_time = (mode == QueryMode::Export
            || (mode == QueryMode::OrderedList && p.from.is_some() && p.to.is_some()))
            && p.q.as_deref().is_none_or(|q| q.trim().is_empty())
            && split_multi(v).len() > 1;
        push_exact(
            &mut sql,
            &mut binds,
            if prefer_time { "+Type" } else { "Type" },
            Some(v),
        );
    }
    if let Some(v) = p.model.as_ref() {
        push_prefix_nocase(&mut sql, &mut binds, "Model", Some(v));
    }
    if let Some(v) = p.status.as_deref().filter(|s| !s.is_empty()) {
        let codes = status_values(v);
        match codes.len() {
            0 => {} // 全部非法段：HTTP 入口已先行 400，这里仅不加过滤
            1 => {
                sql.push_str(" AND Status = ?");
                binds.push(Value::Integer(codes[0]));
            }
            _ => {
                sql.push_str(" AND Status IN (");
                for (i, c) in codes.iter().enumerate() {
                    if i > 0 {
                        sql.push_str(", ");
                    }
                    sql.push('?');
                    binds.push(Value::Integer(*c));
                }
                sql.push(')');
            }
        }
    }
    if let Some(v) = p.backend.as_ref() {
        push_exact(&mut sql, &mut binds, "Backend", Some(v));
    }
    if let Some(v) = p.ip.as_ref() {
        push_prefix_nocase(&mut sql, &mut binds, "IP", Some(v));
    }
    if let Some(v) = p.client.as_ref() {
        push_client(&mut sql, &mut binds, Some(v));
    }
    push_substring(&mut sql, &mut binds, "SessionId", p.session_id.as_ref());
    push_substring(
        &mut sql,
        &mut binds,
        "ParentSessionId",
        p.parent_session_id.as_ref(),
    );
    push_substring(&mut sql, &mut binds, "RequestId", p.request_id.as_ref());
    if let Some(v) = p.apikey.as_ref() {
        push_exact(&mut sql, &mut binds, "ApiKey", Some(v));
    }

    let error_mode = p
        .errors
        .as_deref()
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if error_mode {
        sql.push_str(" AND Status >= 400");
    }

    if let Some(v) = p.q.as_ref().map(|v| v.trim()).filter(|v| !v.is_empty()) {
        let char_count = v.chars().count();
        if char_count >= 2 {
            sql.push_str(" AND fts_match(SearchText, ?)");
            binds.push(Value::Text(fts_query(v)));
            for term in v.split_whitespace().filter(|term| !term.is_empty()) {
                sql.push_str(" AND instr(lower(SearchText), ?) > 0");
                binds.push(Value::Text(term.to_lowercase()));
            }
        } else {
            sql.push_str(" AND SearchText LIKE ? ESCAPE '\\'");
            binds.push(Value::Text(like_contains(v)));
        }
    }

    (sql, binds)
}

fn with_cursor(sql: &mut String, binds: &mut Vec<Value>, cursor: Option<&String>) -> bool {
    let Some(c) = cursor.and_then(|c| parse_cursor(c)) else {
        return false;
    };
    sql.push_str(" AND (TimeMs, id) < (?, ?)");
    binds.push(Value::Integer(c.time_ms));
    binds.push(Value::Integer(c.id));
    true
}

/// 一次多分片查询的输入分片（只读归档或 active）。
#[derive(Clone)]
pub(crate) struct ShardInput {
    pub(crate) id: String,
    pub(crate) store: Arc<AuditStore>,
}

/// 跨分片数据查询：在单个分片上按时间倒序取 `limit + 1` 行，供全局归并。
///
/// 当游标为三段式时，SQL 使用与全局全序一致的分片感知谓词
/// `(TimeMs, id) < 游标 OR ((TimeMs, id) = 游标 AND shard < 游标分片)`
/// 精确排除已返回的游标行，避免每个分片白占一个 `LIMIT` 名额导致的分页漏行。
async fn query_shard(
    store: &AuditStore,
    where_sql: &str,
    binds: &[Value],
    cursor: Option<&CursorKey>,
    limit: i64,
    shard_id: &str,
) -> Result<Vec<(i64, i64, String, Row)>, DbError> {
    let mut data_where = where_sql.to_string();
    let mut data_binds: Vec<Value> = binds.to_vec();
    if let Some(c) = cursor {
        // 先在 Rust 中裁定跨库同键是否可见。独立的上界让查询引擎可以用
        // TimeMs 索引定位到游标，而不是每翻一页都从窗口末尾重扫。
        let inclusive = c.shard.as_deref().is_some_and(|other| shard_id < other);
        data_where.push_str(if inclusive {
            " AND (TimeMs, id) <= (?, ?)"
        } else {
            " AND (TimeMs, id) < (?, ?)"
        });
        data_binds.push(Value::Integer(c.time_ms));
        data_binds.push(Value::Integer(c.id));
    }
    data_binds.push(Value::Integer(limit + 1));

    let data_sql = format!(
        "SELECT {LIST_COLS} FROM records{data_where} ORDER BY TimeMs DESC, id DESC LIMIT ?"
    );
    let rows = store.query(&data_sql, data_binds).await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let (Some(time_ms), Some(id)) = (int(&row, "TimeMs"), int(&row, "id")) else {
            continue;
        };
        out.push((time_ms, id, shard_id.to_string(), row));
    }
    Ok(out)
}

/// 跨分片列表查询：并发查询 active 与命中候选归档，按全局
/// `(TimeMs DESC, id DESC, shard DESC)` 归并、分页，并汇总带上限的总数。
pub(crate) async fn query_records_multi(
    active: &Arc<AuditStore>,
    archives: &[ShardInput],
    params: &ListParams,
) -> Result<(Vec<JsonValue>, Option<String>, i64, bool), DbError> {
    query_records_multi_opts(active, archives, params, QueryMode::List).await
}

/// 与 [`query_records_multi`] 相同，但可跳过每分片的总数统计。
///
/// 导出接口按游标整段遍历、不使用 `total`，而每页都要对每个分片跑一次
/// `COUNT(*)`（冷归档上是索引扫描）；跳过后可显著降低翻页开销。
pub(crate) async fn query_records_multi_opts(
    active: &Arc<AuditStore>,
    archives: &[ShardInput],
    params: &ListParams,
    mode: QueryMode,
) -> Result<(Vec<JsonValue>, Option<String>, i64, bool), DbError> {
    let limit = params.limit.unwrap_or(50).clamp(1, 500);
    let cursor = params.cursor.as_deref().and_then(parse_cursor);
    let page_mode = if mode == QueryMode::List && params.from.is_some() && params.to.is_some() {
        QueryMode::OrderedList
    } else {
        mode
    };
    // Replace the range bound, rather than appending a second TimeMs <= ?:
    // the planner may pick the original bound and repeatedly scan newer rows.
    let (page_where, page_binds) = if let Some(c) = &cursor {
        let mut page = params.clone();
        page.to = Some(page.to.map_or(c.time_ms, |to| to.min(c.time_ms)));
        filters_for(&page, page_mode)
    } else {
        filters_for(params, page_mode)
    };

    let mut all_shards: Vec<ShardInput> = Vec::with_capacity(archives.len() + 1);
    all_shards.push(ShardInput {
        id: ACTIVE_SHARD.to_string(),
        store: active.clone(),
    });
    all_shards.extend(archives.iter().cloned());

    let (total, total_exact) = if mode == QueryMode::List {
        let (where_sql, base_binds) = build_filters(params);
        let count_sql = format!("SELECT COUNT(*) FROM (SELECT 1 FROM records{where_sql} LIMIT ?)");
        let mut total_sum: i64 = 0;
        for shard in &all_shards {
            let mut count_binds = base_binds.clone();
            count_binds.push(Value::Integer(COUNT_CAP));
            let row = shard.store.query_one(&count_sql, count_binds).await?;
            total_sum =
                total_sum.saturating_add(row.map(|r| r.get_i64(0).unwrap_or(0)).unwrap_or(0));
        }
        (total_sum.min(COUNT_CAP), total_sum < COUNT_CAP)
    } else {
        (0, false)
    };

    let shard_futures = all_shards.iter().map(|shard| {
        query_shard(
            &shard.store,
            &page_where,
            &page_binds,
            cursor.as_ref(),
            limit,
            &shard.id,
        )
    });
    let results = futures::future::join_all(shard_futures).await;

    let mut rows: Vec<(i64, i64, String, Row)> = Vec::new();
    for result in results {
        rows.extend(result?);
    }

    // 防御性后置过滤：保证严格小于游标的行才进入下一页。
    if let Some(c) = cursor.as_ref() {
        rows.retain(|(time_ms, id, shard, _)| match c.shard.as_deref() {
            Some(cursor_shard) => (*time_ms, *id, shard.as_str()) < (c.time_ms, c.id, cursor_shard),
            None => (*time_ms, *id) < (c.time_ms, c.id),
        });
    }

    rows.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| b.2.cmp(&a.2))
    });

    let has_more = rows.len() as i64 > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    let next_cursor = if has_more {
        rows.last()
            .map(|(time_ms, id, shard, _)| format_cursor(*time_ms, *id, Some(shard.as_str())))
    } else {
        None
    };

    let items: Vec<JsonValue> = rows
        .into_iter()
        .map(|(_, _, shard, row)| {
            let mut value = row_to_item(&row);
            if let Some(object) = value.as_object_mut() {
                object.insert("shard".to_string(), json!(shard));
            }
            value
        })
        .collect();

    Ok((items, next_cursor, total, total_exact))
}

/// 单库列表查询：只查 active 连接池，行为与历史单库路径完全一致。
pub(crate) async fn query_records_active(
    store: &AuditStore,
    params: &ListParams,
) -> Result<(Vec<JsonValue>, Option<String>, i64, bool), DbError> {
    let (where_sql, base_binds) = build_filters(params);
    let limit = params.limit.unwrap_or(50).clamp(1, 500);

    let mut count_binds = base_binds.clone();
    count_binds.push(Value::Integer(COUNT_CAP));
    let count_sql = format!("SELECT COUNT(*) FROM (SELECT 1 FROM records{where_sql} LIMIT ?)");
    let count_row = store.query_one(&count_sql, count_binds).await?;
    let total: i64 = count_row.map(|r| r.get_i64(0).unwrap_or(0)).unwrap_or(0);
    let total_exact = total < COUNT_CAP;

    // 仅收紧数据页的范围，计数仍使用原始窗口与过滤条件。
    let mut page = params.clone();
    if let Some(c) = params.cursor.as_deref().and_then(parse_cursor) {
        page.to = Some(page.to.map_or(c.time_ms, |to| to.min(c.time_ms)));
    }
    let (mut data_where, mut data_binds) = filters_for(
        &page,
        if params.from.is_some() && params.to.is_some() {
            QueryMode::OrderedList
        } else {
            QueryMode::List
        },
    );
    with_cursor(&mut data_where, &mut data_binds, params.cursor.as_ref());
    data_binds.push(Value::Integer(limit + 1));
    let data_sql = format!(
        "SELECT {LIST_COLS} FROM records{data_where} ORDER BY TimeMs DESC, id DESC LIMIT ?"
    );

    let rows = store.query(&data_sql, data_binds).await?;

    let mut items: Vec<JsonValue> = rows.iter().map(row_to_item).collect();
    let has_more = items.len() as i64 > limit;
    if has_more {
        items.pop();
    }
    let next_cursor = if has_more {
        items.last().and_then(|item| {
            let time_ms = item.get("timeMs")?.as_i64()?;
            let id = item.get("id")?.as_i64()?;
            Some(format_cursor(time_ms, id, None))
        })
    } else {
        None
    };

    Ok((items, next_cursor, total, total_exact))
}

/// 在指定连接池上按 id 取详情行。
pub(crate) async fn fetch_detail_row(
    store: &AuditStore,
    id: i64,
) -> Result<Option<Row>, (StatusCode, String)> {
    let sql = format!("SELECT {DETAIL_COLS} FROM records WHERE id = ?");
    store
        .query_one(&sql, vec![Value::Integer(id)])
        .await
        .map_err(|e| {
            tracing::error!("record detail query failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "query failed".to_string(),
            )
        })
}

/// 在指定连接池上判断记录是否含压缩正文。
pub(crate) async fn has_payload(store: &AuditStore, id: i64) -> bool {
    store
        .query_one(
            "SELECT COUNT(*) FROM payloads WHERE record_id = ?",
            vec![Value::Integer(id)],
        )
        .await
        .ok()
        .flatten()
        .and_then(|row| row.get_i64(0).ok())
        .unwrap_or(0)
        > 0
}

/// 单列 DISTINCT 取值（白名单列），供分面查询复用。
async fn distinct_text(store: &AuditStore, column: &str) -> Vec<String> {
    let sql = format!(
        "SELECT DISTINCT {column} FROM records WHERE {column} IS NOT NULL AND {column} != '' ORDER BY {column} LIMIT 200"
    );
    store
        .query(&sql, Vec::new())
        .await
        .unwrap_or_default()
        .iter()
        .filter_map(|row| row.get_opt_string(0).ok().flatten())
        .collect()
}

/// 分面取值：models/types/backends/clients 四个 DISTINCT 列表。
pub(crate) async fn query_facets(
    store: &AuditStore,
) -> (Vec<String>, Vec<String>, Vec<String>, Vec<String>) {
    let models = distinct_text(store, "Model").await;
    let types = distinct_text(store, "Type").await;
    let backends = distinct_text(store, "Backend").await;
    let clients = distinct_text(store, "ClientName").await;

    (models, types, backends, clients)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_roundtrip_two_and_three_fields() {
        let two = parse_cursor("1789639720742:273").unwrap();
        assert_eq!(
            two,
            CursorKey {
                time_ms: 1789639720742,
                id: 273,
                shard: None,
            }
        );
        assert_eq!(
            format_cursor(two.time_ms, two.id, None),
            "1789639720742:273"
        );

        let three = parse_cursor("1789639720742:273:record_202608").unwrap();
        assert_eq!(
            three,
            CursorKey {
                time_ms: 1789639720742,
                id: 273,
                shard: Some("record_202608".to_string()),
            }
        );
        assert_eq!(
            format_cursor(three.time_ms, three.id, three.shard.as_deref()),
            "1789639720742:273:record_202608"
        );

        assert!(parse_cursor("not-a-cursor").is_none());
        assert!(parse_cursor("1:2:3:4").is_none());
        assert!(parse_cursor("1:2:").is_none());
    }

    #[test]
    fn prefix_upper_sorts_after_every_matching_string() {
        let bound = prefix_upper("gpt");
        assert!("gpt" < bound.as_str());
        assert!("gpt-5.6-sol" < bound.as_str());
        assert!("gptzzz" < bound.as_str());
        assert!("gp" < bound.as_str());
        assert!("gpu" > bound.as_str());
    }

    fn temp_db_path(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        std::env::temp_dir().join(format!(
            "qq_records_query_{}_{}_{}.db",
            std::process::id(),
            tag,
            nanos
        ))
    }

    async fn make_records_db(path: &std::path::Path) -> Arc<AuditStore> {
        AuditStore::open(path, false, std::time::Duration::from_secs(5))
            .await
            .unwrap()
    }

    async fn insert_record(store: &AuditStore, id: i64, time_ms: i64) {
        store
            .execute(
                "INSERT INTO records (id, Time, TimeMs, Model, Prompt) VALUES (?, ?, ?, ?, ?)",
                vec![
                    Value::Integer(id),
                    Value::Text("2026-08-01 00:00:00.000000".to_string()),
                    Value::Integer(time_ms),
                    Value::Text("test-model".to_string()),
                    Value::Text("hello".to_string()),
                ],
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn cross_shard_merge_orders_and_paginates() {
        let active_path = temp_db_path("active");
        let archive_path = temp_db_path("archive");
        let active = make_records_db(&active_path).await;
        let archive_store = make_records_db(&archive_path).await;

        insert_record(&active, 5, 100).await;
        insert_record(&active, 3, 100).await;
        insert_record(&active, 9, 90).await;
        insert_record(&active, 1, 80).await;
        insert_record(&archive_store, 5, 100).await;
        insert_record(&archive_store, 7, 95).await;
        insert_record(&archive_store, 9, 90).await;
        insert_record(&archive_store, 2, 70).await;

        let archives = vec![ShardInput {
            id: "record_202608".to_string(),
            store: archive_store.clone(),
        }];

        let params = ListParams {
            limit: Some(3),
            ..Default::default()
        };
        let (items, next, total, total_exact) = query_records_multi(&active, &archives, &params)
            .await
            .unwrap();
        assert_eq!(total, 8);
        assert!(total_exact);
        assert_eq!(items.len(), 3);
        assert!(next.is_some());

        let collect = |items: &[JsonValue]| -> Vec<(i64, i64, String)> {
            items
                .iter()
                .map(|v| {
                    (
                        v["timeMs"].as_i64().unwrap(),
                        v["id"].as_i64().unwrap(),
                        v["shard"].as_str().unwrap().to_string(),
                    )
                })
                .collect()
        };

        let mut cursor = next;
        let mut collected = collect(&items);
        while let Some(c) = cursor {
            let params = ListParams {
                limit: Some(3),
                cursor: Some(c),
                ..Default::default()
            };
            let (items, next, _, _) = query_records_multi(&active, &archives, &params)
                .await
                .unwrap();
            collected.extend(collect(&items));
            cursor = next;
            assert!(collected.len() <= 8, "分页必须终止且不得产生重复/遗漏");
        }

        let expected = vec![
            (100, 5, "record_202608".to_string()),
            (100, 5, "active".to_string()),
            (100, 3, "active".to_string()),
            (95, 7, "record_202608".to_string()),
            (90, 9, "record_202608".to_string()),
            (90, 9, "active".to_string()),
            (80, 1, "active".to_string()),
            (70, 2, "record_202608".to_string()),
        ];
        assert_eq!(collected, expected);

        drop(active);
        drop(archive_store);
        let _ = std::fs::remove_file(&active_path);
        let _ = std::fs::remove_file(&archive_path);
    }

    #[test]
    fn fts_query_joins_terms_with_and() {
        assert_eq!(fts_query("foo bar"), "foo AND bar");
        assert_eq!(fts_query("a b:c"), "a AND b\\:c");
        assert_eq!(fts_query("   "), "");
    }

    #[test]
    fn split_multi_variants() {
        assert_eq!(split_multi("a,b"), vec!["a", "b"]);
        assert_eq!(split_multi("[a,b]"), vec!["a", "b"]);
        assert_eq!(split_multi(" [ a , b ] "), vec!["a", "b"]);
        assert_eq!(split_multi("a,,b"), vec!["a", "b"]);
        assert_eq!(split_multi("solo"), vec!["solo"]);
        assert_eq!(split_multi(""), Vec::<&str>::new());
        assert_eq!(split_multi("   "), Vec::<&str>::new());
        assert_eq!(split_multi("[ ]"), Vec::<&str>::new());
        // 未成对的方括号按普通字符处理
        assert_eq!(split_multi("[a"), vec!["[a"]);
        assert_eq!(split_multi("a]"), vec!["a]"]);
        // 超过上限截断
        let many: String = (0..(MAX_MULTI_VALUES + 10))
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(split_multi(&many).len(), MAX_MULTI_VALUES);
    }

    /// 单值（无逗号、无方括号）必须生成与多值改造前完全一致的谓词形态，
    /// 保证存量查询的执行计划与绑定参数不变。
    #[test]
    fn single_value_filters_keep_legacy_sql_shape() {
        let p = ListParams {
            type_: Some("responses".to_string()),
            model: Some("gpt".to_string()),
            status: Some("200".to_string()),
            backend: Some("alpha".to_string()),
            ip: Some("192.168.10".to_string()),
            client: Some("httpx".to_string()),
            session_id: Some("sess".to_string()),
            apikey: Some("sk-x".to_string()),
            ..Default::default()
        };
        let (sql, binds) = build_filters(&p);
        assert!(sql.contains(" AND Type = ?"), "{sql}");
        assert!(
            sql.contains(" AND Model COLLATE NOCASE >= ? AND Model COLLATE NOCASE < ?"),
            "{sql}"
        );
        assert!(sql.contains(" AND Status = ?"), "{sql}");
        assert!(sql.contains(" AND Backend = ?"), "{sql}");
        assert!(
            sql.contains(" AND IP COLLATE NOCASE >= ? AND IP COLLATE NOCASE < ?"),
            "{sql}"
        );
        assert!(
            sql.contains(" AND (ClientName LIKE ? ESCAPE '\\' OR UserAgent LIKE ? ESCAPE '\\')"),
            "{sql}"
        );
        assert!(sql.contains(" AND SessionId LIKE ? ESCAPE '\\'"), "{sql}");
        assert!(sql.contains(" AND ApiKey = ?"), "{sql}");
        assert!(!sql.contains(" IN ("), "{sql}");
        assert_eq!(sql.matches('?').count(), binds.len());
    }

    #[test]
    fn multi_value_filters_generate_in_or_predicates() {
        let p = ListParams {
            type_: Some("chat.completions,responses,anthropic.messages".to_string()),
            model: Some("gpt,claude".to_string()),
            status: Some("200,429,500".to_string()),
            backend: Some("[alpha,beta]".to_string()),
            ip: Some("10.0.0,192.168".to_string()),
            client: Some("httpx,curl".to_string()),
            session_id: Some("s1,s2".to_string()),
            apikey: Some("sk-a,sk-b".to_string()),
            ..Default::default()
        };
        let (sql, binds) = build_filters(&p);
        assert!(sql.contains(" AND Type IN (?, ?, ?)"), "{sql}");
        assert!(
            sql.contains(" OR Model COLLATE NOCASE >= ? AND Model COLLATE NOCASE < ?"),
            "{sql}"
        );
        assert!(sql.contains(" AND Status IN (?, ?, ?)"), "{sql}");
        assert!(sql.contains(" AND Backend IN (?, ?)"), "{sql}");
        assert!(
            sql.contains(" OR (ClientName LIKE ? ESCAPE '\\' OR UserAgent LIKE ? ESCAPE '\\')"),
            "{sql}"
        );
        assert!(
            sql.contains(" AND (SessionId LIKE ? ESCAPE '\\' OR SessionId LIKE ? ESCAPE '\\')"),
            "{sql}"
        );
        assert!(sql.contains(" AND ApiKey IN (?, ?)"), "{sql}");
        // 占位符与绑定数一致；status 绑定为整数
        assert_eq!(sql.matches('?').count(), binds.len());
        assert!(
            binds.iter().any(|v| matches!(v, Value::Integer(429))),
            "{binds:?}"
        );
    }

    #[test]
    fn empty_and_invalid_segments_are_ignored() {
        // 空串/纯空白/空段：等价于未提供
        for raw in ["", "   ", ",", " , ", "[]"] {
            let p = ListParams {
                type_: Some(raw.to_string()),
                ..Default::default()
            };
            let (sql, binds) = build_filters(&p);
            assert_eq!(sql, " WHERE 1=1", "raw={raw:?} -> {sql}");
            assert!(binds.is_empty());
        }
        // 非法 status 段被跳过；全部非法时不加过滤（HTTP 入口已先行 400）
        let p = ListParams {
            status: Some("abc".to_string()),
            ..Default::default()
        };
        let (sql, _) = build_filters(&p);
        assert_eq!(sql, " WHERE 1=1");
        let p = ListParams {
            status: Some("200,abc".to_string()),
            ..Default::default()
        };
        let (sql, binds) = build_filters(&p);
        assert!(sql.contains(" AND Status = ?"), "{sql}");
        assert!(binds.iter().any(|v| matches!(v, Value::Integer(200))));
    }

    /// 端到端：多值过滤在真实查询路径（query_records_active）上的命中集合。
    #[tokio::test]
    async fn multi_value_filter_end_to_end() {
        let path = temp_db_path("multi_e2e");
        let store = make_records_db(&path).await;

        let rows: [(i64, i64, &str, &str, i64, &str, &str); 3] = [
            (1, 1000, "chat.completions", "gpt-4o", 200, "sk-a", "sess-1"),
            (2, 2000, "responses", "gpt-5", 429, "sk-b", "sess-2"),
            (
                3,
                3000,
                "anthropic.messages",
                "claude-x",
                500,
                "sk-c",
                "sess-3",
            ),
        ];
        for (id, tms, ty, model, status, key, sess) in rows {
            store
                .execute(
                    "INSERT INTO records (id, Time, TimeMs, Type, Model, Status, ApiKey, SessionId) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    vec![
                        Value::Integer(id),
                        Value::Text("2026-08-01 00:00:00.000000".to_string()),
                        Value::Integer(tms),
                        Value::Text(ty.to_string()),
                        Value::Text(model.to_string()),
                        Value::Integer(status),
                        Value::Text(key.to_string()),
                        Value::Text(sess.to_string()),
                    ],
                )
                .await
                .unwrap();
        }

        let ids = |items: &[JsonValue]| -> Vec<i64> {
            let mut v: Vec<i64> = items.iter().map(|x| x["id"].as_i64().unwrap()).collect();
            v.sort();
            v
        };
        let run = |p: ListParams| {
            let store = store.clone();
            async move {
                let (items, _, _, _) = query_records_active(&store, &p).await.unwrap();
                ids(&items)
            }
        };

        // 等值多值：type / status / apikey
        assert_eq!(
            run(ListParams {
                type_: Some("chat.completions,responses".to_string()),
                ..Default::default()
            })
            .await,
            vec![1, 2]
        );
        assert_eq!(
            run(ListParams {
                status: Some("429,500".to_string()),
                ..Default::default()
            })
            .await,
            vec![2, 3]
        );
        assert_eq!(
            run(ListParams {
                apikey: Some("sk-a,sk-c".to_string()),
                ..Default::default()
            })
            .await,
            vec![1, 3]
        );
        // 方括号语法与裸逗号等价
        assert_eq!(
            run(ListParams {
                type_: Some("[chat.completions,anthropic.messages]".to_string()),
                ..Default::default()
            })
            .await,
            vec![1, 3]
        );
        // 前缀多值：gpt 命中两条，叠加 claude 后全中
        assert_eq!(
            run(ListParams {
                model: Some("gpt".to_string()),
                ..Default::default()
            })
            .await,
            vec![1, 2]
        );
        assert_eq!(
            run(ListParams {
                model: Some("gpt,claude".to_string()),
                ..Default::default()
            })
            .await,
            vec![1, 2, 3]
        );
        // 子串多值：session_id
        assert_eq!(
            run(ListParams {
                session_id: Some("sess-1,sess-3".to_string()),
                ..Default::default()
            })
            .await,
            vec![1, 3]
        );
        // 字段间仍是 AND：type∈{chat,responses} 且 status∈{429,500} → 仅 id=2
        assert_eq!(
            run(ListParams {
                type_: Some("chat.completions,responses".to_string()),
                status: Some("429,500".to_string()),
                ..Default::default()
            })
            .await,
            vec![2]
        );

        drop(store);
        let _ = std::fs::remove_file(&path);
    }
}

#[cfg(test)]
#[path = "records_query_walk_tests.rs"]
mod walk_tests;
