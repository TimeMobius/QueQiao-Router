//! 分片查询（并发受限）：组装分片列表、按时间切片并发扫描。

use chrono::TimeZone;
use once_cell::sync::Lazy;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::Semaphore;

use crate::db::archive::ACTIVE_SHARD;
use crate::db::engine::{DbError, Row, Value};
use crate::db::records_query;
use crate::state::app_state::AppState;

use super::aggregation::col_text;
use super::params::{to_list_params, AnalysisParams, DAY_MS, DISTINCT_CAP};

const SHARD_CONCURRENCY: usize = 8;

/// 限制同时打到 SQLite 的分片查询数，避免跨月/多归档时打开过多连接。
static SHARD_SEM: Lazy<Semaphore> = Lazy::new(|| Semaphore::new(SHARD_CONCURRENCY));

/// 一次多分片查询的输入分片（只读归档或 active）。
#[derive(Clone)]
pub(crate) struct ShardInput {
    pub(crate) id: String,
    pub(crate) store: Arc<crate::db::store::AuditStore>,
    pub(crate) path: Option<std::path::PathBuf>,
    pub(crate) min_ms: Option<i64>,
    pub(crate) max_ms: Option<i64>,
    pub(crate) is_active: bool,
    pub(crate) active_month: Option<i32>,
}

impl ShardInput {
    pub(crate) fn active_month_covered(&self, from: i64, to: i64) -> bool {
        if !self.is_active {
            return false;
        }
        let now = chrono::Local::now().timestamp_millis();
        let Some(active_month) = self.active_month else {
            return false;
        };
        if active_month != crate::db::rotation::yyyymm(chrono::Local::now()) {
            return false;
        }
        let year = active_month / 100;
        let month = (active_month % 100) as u32;
        let month_start = chrono::Local
            .with_ymd_and_hms(year, month, 1, 0, 0, 0)
            .single()
            .map(|date| date.timestamp_millis());
        month_start.is_some_and(|start| from <= start) && to >= now.saturating_sub(5_000)
    }
}

async fn fetch(
    store: &crate::db::store::AuditStore,
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Row>, DbError> {
    store.query(sql, binds.to_vec()).await
}

pub(crate) async fn fetch_one_shard(
    store: &crate::db::store::AuditStore,
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Row>, DbError> {
    let _permit = SHARD_SEM
        .acquire()
        .await
        .map_err(|error| DbError::Shape(format!("shard query semaphore closed: {error}")))?;
    fetch(store, sql, binds).await
}

/// 等待一组已 spawn 的查询任务并收集结果。
///
/// 必须用 `tokio::spawn`：`join_all` 下 sqlx 的 SQLite 查询会在同一任务内串行执行
/// （实测单请求 CPU ≈100%），spawn 后各查询才会落到独立的连接执行线程上。
async fn join_queries(
    tasks: Vec<tokio::task::JoinHandle<Result<Vec<Row>, DbError>>>,
) -> Result<Vec<Vec<Row>>, DbError> {
    let mut out = Vec::with_capacity(tasks.len());
    for task in tasks {
        let rows = task
            .await
            .map_err(|e| DbError::Shape(format!("query task join failed: {e}")))??;
        out.push(rows);
    }
    Ok(out)
}

/// 不切片的整段查询：用于单行汇总或需要跨分片并集的查询。
///
/// 这类查询切片不减少总扫描量，反而成倍放大查询开销，因此只在趋势/维度这类
/// 大结果集上切片。
#[cfg(test)]
pub(super) async fn fetch_all_shards(
    shards: &[ShardInput],
    sql: &str,
    binds: &[Value],
) -> Result<Vec<Vec<Row>>, DbError> {
    let tasks = shards
        .iter()
        .map(|s| {
            let store = s.store.clone();
            let sql = sql.to_string();
            let binds = binds.to_vec();
            tokio::spawn(async move {
                let _permit = SHARD_SEM.acquire().await;
                fetch(&store, &sql, &binds).await
            })
        })
        .collect();
    join_queries(tasks).await
}

/// 将 `[from, to]` 切成至多 4 段连续、无缝、互不重叠的闭区间。
///
/// 闭区间保证每行恰好落入一段（`start_{i+1} == end_i + 1`），因此分段查询的
/// 结果与整段查询完全等价，可直接交给既有的可加合并逻辑。
fn range_slices(from: i64, to: i64) -> Vec<(i64, i64)> {
    let span = to.saturating_sub(from);
    if to <= from || span < DAY_MS {
        return vec![(from, to)];
    }
    let splits = (span / DAY_MS + i64::from(span % DAY_MS != 0)).clamp(1, 4);
    let step = span / splits;
    if splits <= 1 || step <= 0 {
        return vec![(from, to)];
    }
    let mut out = Vec::with_capacity(splits as usize);
    for i in 0..splits {
        let start = if i == 0 {
            from
        } else {
            from.saturating_add(i.saturating_mul(step))
        };
        let end = if i == splits - 1 {
            to
        } else {
            from.saturating_add((i + 1).saturating_mul(step)) - 1
        };
        out.push((start, end));
    }
    out
}

/// 对每个 (分片, 时间片) 组合并发执行一次聚合查询。
///
/// 分片内按时间切片并行扫描，每个组合产出一个 `Vec<SqliteRow>`；既有的
/// `merge_summaries`/`merge_group_map`/`merge_error_maps` 对全部内层向量求和，
/// 因此分片与切片可统一处理，无需改动合并逻辑。
pub(super) async fn fetch_sliced<F>(
    shards: &[ShardInput],
    p: &AnalysisParams,
    from: i64,
    to: i64,
    make_sql: F,
) -> Result<Vec<Vec<Row>>, DbError>
where
    F: Fn(&str) -> String,
{
    fetch_sliced_after(shards, p, from, to, None, make_sql).await
}

/// 与 `fetch_sliced` 相同，但额外限定 `id > after_id`（用于增量水位之后的尾段回扫）。
pub(super) async fn fetch_sliced_after<F>(
    shards: &[ShardInput],
    p: &AnalysisParams,
    from: i64,
    to: i64,
    after_id: Option<i64>,
    make_sql: F,
) -> Result<Vec<Vec<Row>>, DbError>
where
    F: Fn(&str) -> String,
{
    let slices = range_slices(from, to);
    let mut tasks = Vec::with_capacity(shards.len().saturating_mul(slices.len()));
    for shard in shards {
        if !shard.is_active
            && shard.min_ms.is_some_and(|min| min >= from)
            && shard.max_ms.is_some_and(|max| max <= to)
        {
            let store = shard.store.clone();
            let mut params = to_list_params(p, from, to);
            params.from = None;
            params.to = None;
            let (mut where_sql, mut binds) = records_query::build_filters(&params);
            where_sql.push_str(" AND TimeMs IS NOT NULL");
            if let Some(after_id) = after_id {
                where_sql.push_str(" AND id > ?");
                binds.push(Value::Integer(after_id));
            }
            let sql = make_sql(&where_sql);
            tasks.push(tokio::spawn(async move {
                fetch_one_shard(&store, &sql, &binds).await
            }));
            continue;
        }
        for &(slice_from, slice_to) in &slices {
            let store = shard.store.clone();
            let (where_sql, mut binds) =
                records_query::build_filters(&to_list_params(p, slice_from, slice_to));
            let mut where_sql = where_sql;
            if let Some(after_id) = after_id {
                where_sql.push_str(" AND id > ?");
                binds.push(Value::Integer(after_id));
            }
            let sql = make_sql(&where_sql);
            tasks.push(tokio::spawn(async move {
                let _permit = SHARD_SEM.acquire().await;
                fetch(&store, &sql, &binds).await
            }));
        }
    }
    join_queries(tasks).await
}

/// 跨分片精确基数：各分片取 DISTINCT 值后在 Rust 侧并集去重，避免
/// 「各分片 COUNT(DISTINCT) 相加」重复计数。`column` 仅接受白名单字面量。
/// 不切片：切片的 LIMIT 语义会破坏去重并放大开销。
pub(super) async fn distinct_count_across_shards(
    shards: &[ShardInput],
    params: &AnalysisParams,
    from: i64,
    to: i64,
    column: &str,
) -> Result<(usize, bool), DbError> {
    let rows = super::optimized::fetch_optimized(shards, params, from, to, |where_sql| {
        super::sql::distinct_sql(where_sql, column)
    })
    .await?;
    let mut set: HashSet<String> = HashSet::new();
    for shard_rows in &rows {
        for row in shard_rows {
            if let Some(value) = col_text(row, "v") {
                set.insert(value);
            }
        }
    }
    Ok((set.len(), set.len() >= DISTINCT_CAP as usize))
}

/// 组装分片列表：active 恒在首位，命中候选归档追加在后。
///
/// `None` 表示审计库尚未挂载（standby），调用方应返回 503 而不是把空 active
/// 当成「没有数据」。
pub(crate) async fn collect_shards(
    app_state: &Arc<AppState>,
    from: i64,
    to: i64,
) -> Option<Vec<ShardInput>> {
    let candidates = app_state
        .archive_registry
        .candidates(Some(from), Some(to))
        .await;
    let active = app_state.active_db().await?;
    let mut shards = Vec::with_capacity(candidates.len() + 1);
    shards.push(ShardInput {
        id: ACTIVE_SHARD.to_string(),
        store: active,
        path: None,
        min_ms: None,
        max_ms: None,
        is_active: true,
        active_month: Some(
            app_state
                .active_yyyymm
                .load(std::sync::atomic::Ordering::Acquire),
        ),
    });
    for c in &candidates {
        shards.push(ShardInput {
            id: c.id.clone(),
            store: c.store.clone(),
            path: Some(c.path.clone()),
            min_ms: c.min_ms,
            max_ms: c.max_ms,
            is_active: false,
            active_month: None,
        });
    }
    Some(shards)
}

/// 检测归档目录中未被注册的 `record_YYYYMM*` 文件（遗留/不支持分片）。
pub(super) fn skipped_archive_warning(skipped: usize) -> Option<String> {
    (skipped > 0).then(|| format!("{skipped} legacy/unsupported archive shard(s) skipped"))
}

#[cfg(test)]
#[path = "shards_slice_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "shards_full_tests.rs"]
mod full_tests;
