use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::app_error::audit_db_unavailable;
use crate::db::archive::ACTIVE_SHARD;
use crate::db::engine::Row;
use crate::db::store::AuditStore;
// 查询引擎（过滤 DSL / 跨分片查询 / 详情行 / 分面统计）已下沉至 db 层，本模块只做薄封装。
// `build_filters` 的 re-export 仅为 analysis_endpoint 的既有调用路径保留兼容。
pub(crate) use crate::db::records_query::{
    build_filters, row_to_item, split_multi, text, ListParams,
};
use crate::db::records_query::{
    fetch_detail_row, has_payload, query_facets, query_records_active, query_records_multi,
    ShardInput,
};
use crate::state::app_state::AppState;
use std::sync::Arc;

#[derive(Debug, Default, Deserialize)]
pub struct DetailParams {
    pub include: Option<String>,
    /// 指定归档分片 id；`active` 表示当前库。缺省时先查 active，再跨归档唯一匹配。
    pub shard: Option<String>,
}

pub async fn list_records(
    State(app_state): State<Arc<AppState>>,
    Query(params): Query<ListParams>,
) -> Result<Json<Value>, (StatusCode, String)> {
    // status 支持逗号分隔多值；含非法数字段时直接 400，
    // 保持旧版 i64 反序列化对非法输入的严格行为（空值/空段视为未提供）。
    if let Some(raw) = params.status.as_deref() {
        if split_multi(raw).iter().any(|s| s.parse::<i64>().is_err()) {
            return Err((StatusCode::BAD_REQUEST, "invalid status".to_string()));
        }
    }
    // 仅在提供了 from/to 且命中归档分片时才走跨月检索；否则保持单库路径不变。
    let candidates = app_state
        .archive_registry
        .candidates(params.from, params.to)
        .await;
    let Some(active) = app_state.active_db().await else {
        return Err(audit_db_unavailable());
    };
    if candidates.is_empty() {
        return list_records_active(&active, &params).await;
    }

    let archives: Vec<ShardInput> = candidates
        .iter()
        .map(|shard| ShardInput {
            id: shard.id.clone(),
            store: shard.store.clone(),
        })
        .collect();

    let (items, next_cursor, total, total_exact) = query_records_multi(&active, &archives, &params)
        .await
        .map_err(|e| {
            tracing::error!("records multi-shard query failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "query failed".to_string(),
            )
        })?;

    Ok(Json(json!({
        "items": items,
        "nextCursor": next_cursor,
        "total": total,
        "totalExact": total_exact,
    })))
}

/// 默认单库列表路径：只查询 active 连接池，行为与历史版本完全一致。
async fn list_records_active(
    store: &AuditStore,
    params: &ListParams,
) -> Result<Json<Value>, (StatusCode, String)> {
    let (items, next_cursor, total, total_exact) =
        query_records_active(store, params).await.map_err(|e| {
            tracing::error!("records list query failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "query failed".to_string(),
            )
        })?;

    Ok(Json(json!({
        "items": items,
        "nextCursor": next_cursor,
        "total": total,
        "totalExact": total_exact,
    })))
}

/// 组装详情 JSON 的列表字段与明细字段（不含按需正文）。
async fn build_detail_body(row: &Row, store: &AuditStore, id: i64) -> Value {
    let mut body = row_to_item(row);
    let payload = has_payload(store, id).await;
    if let Some(object) = body.as_object_mut() {
        object.insert("prompt".to_string(), json!(text(row, "Prompt")));
        object.insert("requestTail".to_string(), json!(text(row, "RequestTail")));
        object.insert("answer".to_string(), json!(text(row, "Answer")));
        object.insert("toolNames".to_string(), json!(text(row, "ToolNames")));
        object.insert("apiKey".to_string(), json!(text(row, "ApiKey")));
        object.insert("hasPayload".to_string(), json!(payload));
    }
    body
}

/// 按需追加完整请求/响应/请求头（zstd 解压后明文）。
async fn append_body_payload(store: &AuditStore, id: i64, body: &mut Value) {
    let payload = crate::db::records::load_payload_from(store, id).await;
    let (request, response, headers) = payload
        .map(|p| (p.request, p.response, p.headers))
        .unwrap_or_default();
    if let Some(object) = body.as_object_mut() {
        object.insert("request".to_string(), json!(request));
        object.insert("response".to_string(), json!(response));
        object.insert("headers".to_string(), json!(headers));
    }
}

/// 给详情响应补上「会话时间线」入口所需的提示字段。
///
/// 面板据此决定按钮是否可用以及走哪条路径：
/// - 有 `sessionId` → 直接按会话 id 精确查询；
/// - 无 `sessionId` 但有 `fingerprint` → 按对话前缀指纹聚类（方案 C）。
///
/// 指纹是查询时现场算的派生量，不落库（见 `db::session_fingerprint`）。
async fn attach_timeline_hints(body: &mut Value, store: &AuditStore, id: i64) {
    let has_session = body
        .get("sessionId")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    let fingerprint = if has_session {
        None
    } else {
        crate::handlers::session_timeline_api::record_fingerprint(store, id)
            .await
            .ok()
            .flatten()
    };
    if let Some(object) = body.as_object_mut() {
        object.insert("fingerprint".to_string(), json!(fingerprint));
    }
}

pub async fn record_detail(
    State(app_state): State<Arc<AppState>>,
    Path(id): Path<i64>,
    Query(params): Query<DetailParams>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let include_body = params
        .include
        .as_deref()
        .map(|v| v.eq_ignore_ascii_case("body"))
        .unwrap_or(false);

    // 显式指定分片：active 或某个归档，找不到分片即 404。
    if let Some(shard) = params.shard.as_deref() {
        let (store, shard_label) = if shard == ACTIVE_SHARD {
            let Some(store) = app_state.active_db().await else {
                return Err(audit_db_unavailable());
            };
            (store, ACTIVE_SHARD.to_string())
        } else if let Some(archive) = app_state.archive_registry.get(shard).await {
            (archive.store.clone(), archive.id.clone())
        } else {
            return Err((StatusCode::NOT_FOUND, "shard not found".to_string()));
        };

        let Some(row) = fetch_detail_row(&store, id).await? else {
            return Err((StatusCode::NOT_FOUND, "record not found".to_string()));
        };
        let mut body = build_detail_body(&row, &store, id).await;
        if let Some(object) = body.as_object_mut() {
            object.insert("shard".to_string(), json!(shard_label));
        }
        attach_timeline_hints(&mut body, &store, id).await;
        if include_body {
            append_body_payload(&store, id, &mut body).await;
        }
        return Ok(Json(body));
    }

    // 未指定分片：先查 active，命中则保持既有行为（不附加 shard 字段）。
    let Some(active) = app_state.active_db().await else {
        return Err(audit_db_unavailable());
    };
    if let Some(row) = fetch_detail_row(&active, id).await? {
        let mut body = build_detail_body(&row, &active, id).await;
        attach_timeline_hints(&mut body, &active, id).await;
        if include_body {
            append_body_payload(&active, id, &mut body).await;
        }
        return Ok(Json(body));
    }

    // active 未命中：在所有归档中按 id 唯一匹配。
    let shards = app_state.archive_registry.all_shards().await;
    let mut hits: Vec<(Arc<crate::db::archive::ArchiveShard>, Row)> = Vec::new();
    for shard in &shards {
        if let Some(row) = fetch_detail_row(&shard.store, id).await? {
            hits.push((shard.clone(), row));
        }
    }

    match hits.len() {
        0 => Err((StatusCode::NOT_FOUND, "record not found".to_string())),
        1 => {
            if let Some((shard, row)) = hits.into_iter().next() {
                let mut body = build_detail_body(&row, &shard.store, id).await;
                if let Some(object) = body.as_object_mut() {
                    object.insert("shard".to_string(), json!(shard.id));
                }
                attach_timeline_hints(&mut body, &shard.store, id).await;
                if include_body {
                    append_body_payload(&shard.store, id, &mut body).await;
                }
                return Ok(Json(body));
            }
            Err((StatusCode::NOT_FOUND, "record not found".to_string()))
        }
        _ => {
            let mut ids: Vec<String> = vec!["ambiguous_record_id".to_string()];
            ids.extend(hits.iter().map(|(shard, _)| shard.id.clone()));
            Err((
                StatusCode::CONFLICT,
                serde_json::to_string(&ids).unwrap_or_else(|_| "ambiguous_record_id".to_string()),
            ))
        }
    }
}

pub async fn record_facets(
    State(app_state): State<Arc<AppState>>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let Some(store) = app_state.active_db().await else {
        return Err(audit_db_unavailable());
    };

    if let Some(facets) = crate::db::aggregate::active_facets(
        &crate::db::resolve_db_path(),
        crate::db::archive::ACTIVE_SHARD,
        &store,
    )
    .await
    {
        return Ok(Json(json!({
            "models": facets.models,
            "types": facets.types,
            "backends": facets.backends,
            "clients": facets.clients,
        })));
    }

    let (models, types, backends, clients) = query_facets(&store).await;

    Ok(Json(json!({
        "models": models,
        "types": types,
        "backends": backends,
        "clients": clients,
    })))
}
