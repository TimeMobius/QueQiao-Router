//! 派生汇总库：把不可变归档预聚合成按本地自然日的统计，供分析接口快速读取。
//!
//! 该库是**纯派生数据**：可随时删除，缺失或指纹不符时调用方回退到扫描路径。
//! 文件与审计库同目录（Docker 只持久化 `logs/`），默认名 `audit_aggregates.db`。

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{Datelike, Local, TimeZone};
use std::sync::Arc;
use tokio::sync::OnceCell;
use tracing::{info, warn};

use crate::db::engine::{Db, DbError, OpenOptions as DbOpenOptions, Value};
use crate::db::store::AuditStore;

/// 汇总库 schema 版本；结构变化时递增，旧库会被重建。
pub(crate) const SCHEMA_VERSION: i64 = 1;
/// 直方图桶宽与上限，必须与 `analysis_api::params` 保持一致。
pub(crate) const HIST_BUCKET_MS: i64 = 50;
pub(crate) const HIST_CAP_MS: i64 = 60_000;
pub(crate) const HIST_BUCKETS: usize = (HIST_CAP_MS / HIST_BUCKET_MS) as usize + 1;

/// 预聚合的分组维度（与 `dimension_expr` 的白名单一致，`hour` 除外）。
pub(crate) const DIMS: [&str; 7] = [
    "model", "apikey", "ip", "type", "backend", "client", "status",
];

const ROLLUP_FILE: &str = "audit_aggregates.db";
const BUILD_BATCH: i64 = 5_000;
const LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// 单块扫描行数上限：每块的累加结果都要驻留内存，块越小峰值内存越低。
const DEFAULT_BLOCK_ROWS: i64 = 20_000;
/// 单轮时间预算：到期提交当前块并让出，下个触发点从断点继续。
const DEFAULT_TIME_BUDGET: Duration = Duration::from_secs(1_800);

/// 一轮 rollup 的执行限额。分块 + 限时让长任务变成可中断、可续跑的小段：
/// 任何时刻进程被杀，已提交的块都已落盘进度，下一轮从断点继续。
#[derive(Debug, Clone, Copy)]
pub struct MaintenanceLimits {
    pub block_rows: i64,
    pub time_budget: Duration,
}

impl Default for MaintenanceLimits {
    fn default() -> Self {
        Self {
            block_rows: DEFAULT_BLOCK_ROWS,
            time_budget: DEFAULT_TIME_BUDGET,
        }
    }
}

impl MaintenanceLimits {
    /// 由配置构造，非法值回退到默认（`block_rows` 至少 1000，防止退化成逐行提交）。
    pub fn new(block_rows: Option<i64>, time_budget_secs: Option<u64>) -> Self {
        let defaults = Self::default();
        Self {
            block_rows: block_rows
                .filter(|rows| *rows >= 1_000)
                .unwrap_or(defaults.block_rows),
            time_budget: time_budget_secs
                .filter(|secs| *secs > 0)
                .map(Duration::from_secs)
                .unwrap_or(defaults.time_budget),
        }
    }
}

const DDL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS shard_meta (
        shard_id TEXT PRIMARY KEY,
        path TEXT NOT NULL,
        size INTEGER NOT NULL,
        mtime_ms INTEGER NOT NULL,
        row_count INTEGER NOT NULL,
        min_ms INTEGER,
        max_ms INTEGER,
        schema_version INTEGER NOT NULL,
        built_at_ms INTEGER NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS day_agg (
        shard_id TEXT NOT NULL,
        day_ms INTEGER NOT NULL,
        rows_all INTEGER NOT NULL,
        counted INTEGER NOT NULL,
        success INTEGER NOT NULL,
        errors INTEGER NOT NULL,
        prompt_tokens INTEGER NOT NULL,
        completion_tokens INTEGER NOT NULL,
        total_tokens INTEGER NOT NULL,
        latency_sum REAL NOT NULL,
        latency_count INTEGER NOT NULL,
        latency_max REAL NOT NULL,
        ttft_sum REAL NOT NULL,
        ttft_count INTEGER NOT NULL,
        PRIMARY KEY (shard_id, day_ms)
    )",
    "CREATE TABLE IF NOT EXISTS day_dim (
        shard_id TEXT NOT NULL,
        day_ms INTEGER NOT NULL,
        dim TEXT NOT NULL,
        value TEXT NOT NULL,
        rows_all INTEGER NOT NULL,
        counted INTEGER NOT NULL,
        success INTEGER NOT NULL,
        errors INTEGER NOT NULL,
        prompt_tokens INTEGER NOT NULL,
        completion_tokens INTEGER NOT NULL,
        total_tokens INTEGER NOT NULL,
        latency_sum REAL NOT NULL,
        latency_count INTEGER NOT NULL,
        latency_max REAL NOT NULL,
        ttft_sum REAL NOT NULL,
        ttft_count INTEGER NOT NULL,
        PRIMARY KEY (shard_id, day_ms, dim, value)
    )",
    "CREATE TABLE IF NOT EXISTS day_hist (
        shard_id TEXT NOT NULL,
        day_ms INTEGER NOT NULL,
        kind TEXT NOT NULL,
        buckets BLOB NOT NULL,
        PRIMARY KEY (shard_id, day_ms, kind)
    )",
    "CREATE TABLE IF NOT EXISTS day_distinct (
        shard_id TEXT NOT NULL,
        day_ms INTEGER NOT NULL,
        dim TEXT NOT NULL,
        value TEXT NOT NULL,
        PRIMARY KEY (shard_id, day_ms, dim, value)
    )",
    "CREATE INDEX IF NOT EXISTS idx_day_dim_lookup ON day_dim(shard_id, dim, day_ms)",
    "CREATE INDEX IF NOT EXISTS idx_day_distinct_lookup ON day_distinct(shard_id, dim, day_ms)",
    "CREATE INDEX IF NOT EXISTS idx_day_hist_lookup ON day_hist(shard_id, day_ms)",
    "CREATE TABLE IF NOT EXISTS active_state (
        shard_id TEXT PRIMARY KEY,
        last_id INTEGER NOT NULL,
        max_time_ms INTEGER NOT NULL DEFAULT 0,
        last_time_ms INTEGER NOT NULL DEFAULT 0,
        dev INTEGER NOT NULL DEFAULT 0,
        ino INTEGER NOT NULL DEFAULT 0,
        updated_at_ms INTEGER NOT NULL
    )",
    // 归档分片构建进度。存在该行表示该分片的 `day_*` 表只是部分结果，
    // 只有构建完成并写入 `shard_meta` 后才删除——这样中途中断（内存压力、
    // 重启、内核崩溃）后可以从断点续跑，而不是每轮都从 `id = MIN` 全量重来。
    "CREATE TABLE IF NOT EXISTS build_state (
        shard_id TEXT PRIMARY KEY,
        last_id INTEGER NOT NULL,
        scanned INTEGER NOT NULL DEFAULT 0,
        source_path TEXT NOT NULL,
        size INTEGER NOT NULL,
        mtime_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
    )",
];

type RollupStore = (PathBuf, Arc<Db>);

/// rollup 库的打开缓存：同一路径只初始化一次。
///
/// 用 tokio 的 `OnceCell` 而不是同步版本：首次打开要建库 + 跑 DDL + WAL
/// checkpoint，面板突发时多个请求会同时初始化；同步 `OnceCell` 下每个请求
/// 都会各开一次库（输的那份直接丢弃），既浪费又各自占住一个 worker。
struct RollupCache {
    cell: OnceCell<RollupStore>,
}

impl RollupCache {
    const fn new() -> Self {
        Self {
            cell: OnceCell::const_new(),
        }
    }

    /// 取得（必要时初始化）rollup 库句柄。初始化走全局闸门。
    pub(crate) async fn open(&self, audit_path: &Path) -> Result<Arc<Db>, DbError> {
        let path = rollup_path(audit_path);
        let (cached_path, db) = self
            .cell
            .get_or_try_init(|| async {
                let _permit = crate::db::gate::acquire().await?;
                open_rollup_db(&path).await
            })
            .await?;
        if cached_path == &path {
            return Ok(db.clone());
        }
        // 路径不同（正常不会发生：调用方都传 active 库路径）：一次性打开，
        // 不覆盖已缓存的句柄。
        let _permit = crate::db::gate::acquire().await?;
        open_rollup_db(&path).await.map(|(_, db)| db)
    }
}

static STORE: RollupCache = RollupCache::new();

/// 可加合的计数结构，语义与 `analysis_api::sql` 中的聚合完全一致。
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Acc {
    pub(crate) rows_all: i64,
    pub(crate) counted: i64,
    pub(crate) success: i64,
    pub(crate) errors: i64,
    pub(crate) prompt_tokens: i64,
    pub(crate) completion_tokens: i64,
    pub(crate) total_tokens: i64,
    pub(crate) latency_sum: f64,
    pub(crate) latency_count: i64,
    pub(crate) latency_max: f64,
    pub(crate) ttft_sum: f64,
    pub(crate) ttft_count: i64,
}

impl Acc {
    pub(crate) fn add(&mut self, other: &Acc) {
        self.rows_all += other.rows_all;
        self.counted += other.counted;
        self.success += other.success;
        self.errors += other.errors;
        self.prompt_tokens += other.prompt_tokens;
        self.completion_tokens += other.completion_tokens;
        self.total_tokens += other.total_tokens;
        self.latency_sum += other.latency_sum;
        self.latency_count += other.latency_count;
        self.latency_max = self.latency_max.max(other.latency_max);
        self.ttft_sum += other.ttft_sum;
        self.ttft_count += other.ttft_count;
    }

    fn observe(
        &mut self,
        status: Option<i64>,
        tokens: (i64, i64, i64),
        latency: Option<f64>,
        ttft: Option<f64>,
    ) {
        self.rows_all += 1;
        if let Some(status) = status.filter(|value| *value >= 200) {
            self.counted += 1;
            if status < 400 {
                self.success += 1;
            }
        }
        if status.is_some_and(|value| value >= 400) {
            self.errors += 1;
        }
        self.prompt_tokens += tokens.0;
        self.completion_tokens += tokens.1;
        self.total_tokens += tokens.2;
        if let Some(value) = latency {
            self.latency_sum += value;
            self.latency_count += 1;
            self.latency_max = self.latency_max.max(value);
        }
        if let Some(value) = ttft {
            self.ttft_sum += value;
            self.ttft_count += 1;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct DayAgg {
    pub(crate) day_ms: i64,
    pub(crate) acc: Acc,
}

/// 一次范围读取的结果。
#[derive(Debug, Default)]
pub(crate) struct Slice {
    pub(crate) days: Vec<DayAgg>,
    /// 全范围按维度值累加后的结果（已合并同日多行）。
    pub(crate) dims: HashMap<&'static str, HashMap<String, Acc>>,
    pub(crate) distinct: HashMap<&'static str, Vec<String>>,
    pub(crate) latency_hist: HashMap<i64, i64>,
    pub(crate) ttft_hist: HashMap<i64, i64>,
}

/// 汇总库路径：与审计库同目录。
pub(crate) fn rollup_path(audit_path: &Path) -> PathBuf {
    let directory = audit_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    directory.join(ROLLUP_FILE)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn local_day_ms(timestamp_ms: i64) -> Option<i64> {
    let datetime = Local.timestamp_millis_opt(timestamp_ms).single()?;
    Local
        .with_ymd_and_hms(datetime.year(), datetime.month(), datetime.day(), 0, 0, 0)
        .single()
        .map(|value| value.timestamp_millis())
}

/// 本地日边界（含 DST 导致的 23/25 小时日）。
pub(crate) fn next_local_day(day_ms: i64) -> Option<i64> {
    let datetime = Local.timestamp_millis_opt(day_ms).single()?;
    datetime
        .checked_add_signed(chrono::Duration::days(1))
        .and_then(|next| {
            Local
                .with_ymd_and_hms(next.year(), next.month(), next.day(), 0, 0, 0)
                .single()
        })
        .map(|value| value.timestamp_millis())
}

pub(crate) fn local_day_label(day_ms: i64, month: bool) -> Option<String> {
    let datetime = Local.timestamp_millis_opt(day_ms).single()?;
    Some(if month {
        format!("{:04}-{:02}", datetime.year(), datetime.month())
    } else {
        format!(
            "{:04}-{:02}-{:02}",
            datetime.year(),
            datetime.month(),
            datetime.day()
        )
    })
}

async fn open_store(audit_path: &Path) -> Result<Arc<Db>, DbError> {
    STORE.open(audit_path).await
}

/// 真正的打开 + 建表 + 迁移到当前 schema 版本（只由 [`RollupCache`] 调用）。
async fn open_rollup_db(path: &Path) -> Result<RollupStore, DbError> {
    let db = Db::open(path, DbOpenOptions::default()).await?;
    let conn = db.connect()?;
    for ddl in DDL {
        conn.execute_batch(ddl).await?;
    }
    let _ = conn
        .execute_batch(
            "ALTER TABLE active_state ADD COLUMN last_time_ms INTEGER NOT NULL DEFAULT 0",
        )
        .await;
    let _ = conn
        .execute_batch("ALTER TABLE active_state ADD COLUMN max_time_ms INTEGER NOT NULL DEFAULT 0")
        .await;
    conn.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))
        .await?;
    // 首次打开时合并上次进程遗留的 WAL，避免主文件长期停留在 4KB。
    if let Err(error) = conn
        .query("PRAGMA wal_checkpoint(TRUNCATE)", Vec::new())
        .await
    {
        tracing::debug!(%error, "rollup open checkpoint skipped");
    }
    Ok((path.to_path_buf(), Arc::new(db)))
}

/// 文件指纹（大小 + mtime）。在 `spawn_blocking` 中调用：归档在 NFS 上时
/// `metadata` 是同步 RPC，直接在 tokio worker 上调用会把执行线程卡住。
fn file_stamp_sync(path: &Path) -> Option<(i64, i64)> {
    let metadata = fs::metadata(path).ok()?;
    let size = i64::try_from(metadata.len()).ok()?;
    let mtime = metadata.modified().ok()?;
    let mtime_ms = i64::try_from(mtime.duration_since(UNIX_EPOCH).ok()?.as_millis()).ok()?;
    Some((size, mtime_ms))
}

/// `file_stamp_sync` 的非阻塞包装。
async fn file_stamp(path: &Path) -> Option<(i64, i64)> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || file_stamp_sync(&path))
        .await
        .ok()
        .flatten()
}

/// 校验汇总是否与当前归档文件匹配。
async fn valid(
    db: &Db,
    shard_id: &str,
    path: &Path,
    min_ms: Option<i64>,
    max_ms: Option<i64>,
) -> bool {
    let Some((size, mtime_ms)) = file_stamp(path).await else {
        return false;
    };
    let Ok(conn) = db.connect() else {
        return false;
    };
    let row = conn
        .query_one(
            "SELECT size, mtime_ms, min_ms, max_ms, schema_version FROM shard_meta WHERE shard_id = ?",
            vec![Value::Text(shard_id.to_string())],
        )
        .await
        .ok()
        .flatten();
    let Some(row) = row else {
        return false;
    };
    row.get_i64(4).ok() == Some(SCHEMA_VERSION)
        && row.get_i64(0).ok() == Some(size)
        && row.get_i64(1).ok() == Some(mtime_ms)
        && row.get_opt_i64(2).ok().flatten() == min_ms
        && row.get_opt_i64(3).ok().flatten() == max_ms
}

/// 读取指定归档在整日区间内的汇总；不可用时返回 `None`。
pub(crate) async fn read_slice(
    audit_path: &Path,
    shard_id: &str,
    archive_path: &Path,
    min_ms: Option<i64>,
    max_ms: Option<i64>,
    first_day: i64,
    end_day_exclusive: i64,
) -> Option<Slice> {
    if end_day_exclusive <= first_day {
        return Some(Slice::default());
    }
    let db = open_store(audit_path).await.ok()?;
    if !valid(&db, shard_id, archive_path, min_ms, max_ms).await {
        return None;
    }
    read_range(&db, shard_id, first_day, end_day_exclusive).await
}

/// 读取 active 分片在整日区间内的汇总；该分片的汇总尚未构建时返回 `None`。
pub(crate) async fn read_active_slice(
    audit_path: &Path,
    shard_id: &str,
    first_day: i64,
    end_day_exclusive: i64,
) -> Option<Slice> {
    if end_day_exclusive <= first_day {
        return Some(Slice::default());
    }
    let db = open_store(audit_path).await.ok()?;
    active_state(&db, shard_id).await.ok()??;
    read_range(&db, shard_id, first_day, end_day_exclusive).await
}

async fn read_range(
    db: &Db,
    shard_id: &str,
    first_day: i64,
    end_day_exclusive: i64,
) -> Option<Slice> {
    let conn = db.connect().ok()?;
    let mut slice = Slice::default();

    let rows = conn
        .query(
            "SELECT day_ms, rows_all, counted, success, errors, prompt_tokens, completion_tokens, \
             total_tokens, latency_sum, latency_count, latency_max, ttft_sum, ttft_count \
             FROM day_agg WHERE shard_id = ? AND day_ms >= ? AND day_ms < ?",
            vec![
                Value::Text(shard_id.to_string()),
                Value::Integer(first_day),
                Value::Integer(end_day_exclusive),
            ],
        )
        .await
        .ok()?;
    for row in &rows {
        slice.days.push(DayAgg {
            day_ms: row.get_i64(0).ok()?,
            acc: acc_from_row(row, 1)?,
        });
    }

    for dim in DIMS {
        let rows = conn
            .query(
                "SELECT value, SUM(rows_all), SUM(counted), SUM(success), SUM(errors), \
                 SUM(prompt_tokens), SUM(completion_tokens), SUM(total_tokens), \
                 SUM(latency_sum), SUM(latency_count), MAX(latency_max), \
                 SUM(ttft_sum), SUM(ttft_count) \
                 FROM day_dim WHERE shard_id = ? AND dim = ? AND day_ms >= ? AND day_ms < ? \
                 GROUP BY value",
                vec![
                    Value::Text(shard_id.to_string()),
                    Value::Text(dim.to_string()),
                    Value::Integer(first_day),
                    Value::Integer(end_day_exclusive),
                ],
            )
            .await
            .ok()?;
        let mut values = HashMap::new();
        for row in &rows {
            let value = row.get_opt_string(0).ok()??;
            values.insert(value, acc_from_row(row, 1)?);
        }
        slice.dims.insert(dim, values);
    }

    for dim in ["model", "ip"] {
        let rows = conn
            .query(
                "SELECT DISTINCT value FROM day_distinct \
                 WHERE shard_id = ? AND dim = ? AND day_ms >= ? AND day_ms < ?",
                vec![
                    Value::Text(shard_id.to_string()),
                    Value::Text(dim.to_string()),
                    Value::Integer(first_day),
                    Value::Integer(end_day_exclusive),
                ],
            )
            .await
            .ok()?;
        let mut values = Vec::with_capacity(rows.len());
        for row in &rows {
            values.push(row.get_opt_string(0).ok()??);
        }
        slice.distinct.insert(dim, values);
    }

    let rows = conn
        .query(
            "SELECT kind, buckets FROM day_hist WHERE shard_id = ? AND day_ms >= ? AND day_ms < ?",
            vec![
                Value::Text(shard_id.to_string()),
                Value::Integer(first_day),
                Value::Integer(end_day_exclusive),
            ],
        )
        .await
        .ok()?;
    for row in &rows {
        let Some(kind) = row.get_opt_str(0).ok().flatten() else {
            continue;
        };
        let blob = row.get_opt_blob(1).ok().flatten()?.to_vec();
        let target = if kind == "latency" {
            &mut slice.latency_hist
        } else {
            &mut slice.ttft_hist
        };
        merge_blob(target, &blob)?;
    }
    Some(slice)
}

struct ActiveState {
    last_id: i64,
    max_time_ms: i64,
    last_time_ms: i64,
    identity: (i64, i64),
}

async fn active_state(db: &Db, shard_id: &str) -> Result<Option<ActiveState>, DbError> {
    let conn = db.connect()?;
    let row = conn
        .query_one(
            "SELECT last_id, max_time_ms, last_time_ms, dev, ino FROM active_state WHERE shard_id = ?",
            vec![Value::Text(shard_id.to_string())],
        )
        .await?;
    match row {
        Some(row) => Ok(Some(ActiveState {
            last_id: row.get_i64(0)?,
            max_time_ms: row.get_i64(1)?,
            last_time_ms: row.get_i64(2)?,
            identity: (row.get_i64(3)?, row.get_i64(4)?),
        })),
        None => Ok(None),
    }
}

/// active 汇总允许的最大滞后：超过后查询路径会后台触发一次增量补齐。
pub(crate) const ACTIVE_ROLLUP_MAX_AGE_MS: i64 = 3_600_000;

/// active 分片的增量水位：`last_id` 之后的行尚未进入汇总，
/// `max_time_ms` 是已汇总记录的最大时间戳。
#[derive(Debug, Clone, Copy)]
pub(crate) struct ActiveWatermark {
    pub(crate) last_id: i64,
    pub(crate) max_time_ms: i64,
}

/// 读取 active 分片当前的汇总水位；尚未构建过时返回 `None`。
pub(crate) async fn active_watermark(audit_path: &Path, shard_id: &str) -> Option<ActiveWatermark> {
    let db = open_store(audit_path).await.ok()?;
    let state = active_state(&db, shard_id).await.ok()??;
    Some(ActiveWatermark {
        last_id: state.last_id,
        max_time_ms: state.max_time_ms,
    })
}

/// 距上次增量构建是否已超过 `max_age_ms`；从未构建过视为已过期。
pub(crate) async fn active_rollup_stale(
    audit_path: &Path,
    shard_id: &str,
    max_age_ms: i64,
) -> bool {
    match active_watermark(audit_path, shard_id).await {
        Some(watermark) => now_ms().saturating_sub(watermark.max_time_ms) > max_age_ms,
        None => true,
    }
}

/// 是否启用派生汇总（`ANALYSIS_ROLLUP=off` 可关闭）。
pub(crate) fn enabled() -> bool {
    !std::env::var("ANALYSIS_ROLLUP")
        .map(|value| value.eq_ignore_ascii_case("off"))
        .unwrap_or(false)
}

/// 完整自然日区间 `[first_full, full_end)`；无完整自然日时退化为 `(from, from)`。
pub(crate) fn full_day_bounds(from: i64, to: i64) -> Option<(i64, i64)> {
    let from_day = local_day_ms(from)?;
    let first_full = if from == from_day {
        from_day
    } else {
        next_local_day(from_day)?
    };
    let to_day = local_day_ms(to)?;
    let to_day_end = next_local_day(to_day)?;
    let full_end = if to + 1 >= to_day_end {
        to_day_end
    } else {
        to_day
    };
    Some((first_full, full_end))
}

/// 完整日之外的边界窗口，必须逐段回扫原始库。
pub(crate) fn correction_windows(
    from: i64,
    to: i64,
    first_full: i64,
    full_end: i64,
) -> Vec<(i64, i64)> {
    let mut windows = Vec::new();
    if from < first_full {
        windows.push((from, first_full - 1));
    }
    if full_end <= to {
        windows.push((full_end, to));
    }
    windows
}

fn file_identity_sync(path: &Path) -> (i64, i64) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Ok(metadata) = fs::metadata(path) {
            return (metadata.dev() as i64, metadata.ino() as i64);
        }
    }
    (0, 0)
}

/// `file_identity_sync` 的非阻塞包装（NFS 上的 `metadata` 是同步 RPC）。
async fn file_identity(path: &Path) -> (i64, i64) {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || file_identity_sync(&path))
        .await
        .unwrap_or((0, 0))
}

async fn shard_rollup_rows(db: &Db, shard_id: &str) -> Result<i64, DbError> {
    let conn = db.connect()?;
    let row = conn
        .query_one(
            "SELECT COUNT(*) FROM day_agg WHERE shard_id = ?",
            vec![Value::Text(shard_id.to_string())],
        )
        .await?;
    Ok(row
        .and_then(|row| row.get_opt_i64(0).ok().flatten())
        .unwrap_or(0))
}

async fn max_record_id(store: &AuditStore) -> Result<i64, DbError> {
    let rows = store
        .query("SELECT MAX(id) AS max_id FROM records", Vec::new())
        .await?;
    Ok(rows
        .first()
        .and_then(|row| row.get_opt_i64(0).ok().flatten())
        .unwrap_or(0))
}

/// active 分片是否已聚合到 `needed_ms`（通常为最后一个完整自然日的末尾）。
pub(crate) async fn active_caught_up(
    audit_path: &Path,
    shard_id: &str,
    store: &AuditStore,
    needed_ms: i64,
) -> bool {
    let Ok(db) = open_store(audit_path).await else {
        return false;
    };
    let Ok(Some(state)) = active_state(&db, shard_id).await else {
        return false;
    };
    if state.max_time_ms >= needed_ms {
        return true;
    }
    let pending = store
        .query(
            "SELECT 1 FROM records WHERE id > ? AND TimeMs IS NOT NULL AND TimeMs <= ? LIMIT 1",
            vec![Value::Integer(state.last_id), Value::Integer(needed_ms)],
        )
        .await;
    matches!(pending, Ok(rows) if rows.is_empty())
}

/// 日志记录页筛选取值（模型/类型/后端/客户端）。
pub(crate) struct Facets {
    pub(crate) models: Vec<String>,
    pub(crate) types: Vec<String>,
    pub(crate) backends: Vec<String>,
    pub(crate) clients: Vec<String>,
}

/// 从 active 汇总读取筛选取值；汇总未覆盖到昨天时返回 `None` 并触发后台补齐。
pub(crate) async fn active_facets(
    audit_path: &Path,
    shard_id: &str,
    store: &Arc<AuditStore>,
) -> Option<Facets> {
    let today = local_day_ms(now_ms())?;
    if !active_caught_up(audit_path, shard_id, store.as_ref(), today - 1).await {
        if claim_build_spawn(30_000) {
            let path = audit_path.to_path_buf();
            let shard_id = shard_id.to_string();
            let store = store.clone();
            tokio::spawn(async move {
                if let Err(error) = ensure_active(&path, &shard_id, &store).await {
                    tracing::warn!(%error, "active rollup unavailable; facets uses scan path");
                }
            });
        }
        return None;
    }
    let db = open_store(audit_path).await.ok()?;
    let conn = db.connect().ok()?;
    let mut values: [Vec<String>; 4] = Default::default();
    for (index, dim) in ["model", "type", "backend", "client"].iter().enumerate() {
        let rows = conn
            .query(
                "SELECT DISTINCT value FROM day_dim WHERE shard_id = ? AND dim = ? \
                 AND value <> 'Unknown' ORDER BY value LIMIT 200",
                vec![
                    Value::Text(shard_id.to_string()),
                    Value::Text((*dim).to_string()),
                ],
            )
            .await
            .ok()?;
        for row in &rows {
            if let Some(value) = row.get_opt_string(0).ok().flatten() {
                values[index].push(value);
            }
        }
    }
    let [models, types, backends, clients] = values;
    Some(Facets {
        models,
        types,
        backends,
        clients,
    })
}

/// 后台重建去抖：`min_interval_ms` 内只放行一次。
pub(crate) fn claim_build_spawn(min_interval_ms: i64) -> bool {
    static LAST_SPAWN_MS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
    let now = now_ms();
    let last = LAST_SPAWN_MS.load(std::sync::atomic::Ordering::Relaxed);
    if now.saturating_sub(last) < min_interval_ms {
        return false;
    }
    LAST_SPAWN_MS.store(now, std::sync::atomic::Ordering::Relaxed);
    true
}

async fn clear_shard(db: &Db, shard_id: &str) -> Result<(), DbError> {
    let conn = db.connect()?;
    for table in [
        "day_agg",
        "day_dim",
        "day_hist",
        "day_distinct",
        "shard_meta",
        "build_state",
    ] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE shard_id = ?"),
            vec![Value::Text(shard_id.to_string())],
        )
        .await?;
    }
    Ok(())
}

async fn acquire_build_lock(audit_path: &Path) -> Result<std::fs::File, DbError> {
    let lock_path = PathBuf::from(format!("{}.lock", rollup_path(audit_path).display()));
    // 打开锁文件是同步 RPC（汇总库与审计库同在 NFS 上），放到阻塞线程池执行。
    let open_path = lock_path.clone();
    let lock = tokio::task::spawn_blocking(move || {
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&open_path)
    })
    .await
    .map_err(|error| DbError::Shape(format!("rollup lock task failed: {error}")))?
    .map_err(|error| DbError::Shape(format!("cannot open rollup lock: {error}")))?;
    let deadline = tokio::time::Instant::now() + LOCK_TIMEOUT;
    loop {
        match lock.try_lock() {
            Ok(()) => return Ok(lock),
            Err(std::fs::TryLockError::WouldBlock) => {
                if tokio::time::Instant::now() >= deadline {
                    return Err(DbError::Driver(turso::Error::Busy(
                        "rollup lock timed out".to_string(),
                    )));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(std::fs::TryLockError::Error(error)) => {
                return Err(DbError::Shape(format!("cannot lock rollup: {error}")));
            }
        }
    }
}

#[derive(Default)]
struct Delta {
    max_time_ms: i64,
    last_time_ms: i64,
    days: HashMap<i64, Acc>,
    dims: HashMap<(&'static str, i64, String), Acc>,
    distinct: HashSet<(&'static str, i64, String)>,
    hist: HashMap<(i64, &'static str), Vec<u32>>,
    max_id: i64,
    scanned: i64,
}

/// 一块扫描的结果：`last_id` 是已消费到的游标，`exhausted` 表示后面没有行了。
struct ScanBlock {
    delta: Delta,
    last_id: i64,
    exhausted: bool,
}

/// 从 `last_id` 之后最多扫描 `max_rows` 行，返回一块累加结果。
///
/// 分块是断点续跑的基础：块的结果经 [`apply_deltas`] 落盘后，水位与聚合值
/// 一起提交，进程在任意时刻中断都不会丢掉已扫描的进度。
async fn scan_block(store: &AuditStore, last_id: i64, max_rows: i64) -> Result<ScanBlock, DbError> {
    let budget = max_rows.max(1);
    let mut delta = Delta {
        max_id: last_id,
        ..Delta::default()
    };
    let mut cursor = last_id;
    loop {
        let remaining = budget - delta.scanned;
        if remaining <= 0 {
            // 刚好扫满预算：多取一行判断是否还有后续，避免每次续跑都空转一轮。
            let more = store
                .query(
                    "SELECT 1 FROM records WHERE id > ? LIMIT 1",
                    vec![Value::Integer(cursor)],
                )
                .await?;
            let exhausted = more.is_empty();
            return Ok(ScanBlock {
                delta,
                last_id: cursor,
                exhausted,
            });
        }
        let limit = remaining.min(BUILD_BATCH);
        let rows = store
            .query(
                "SELECT id, TimeMs, Model, ApiKey, IP, Type, Backend, ClientName, Status, \
                 PromptTokens, CompletionTokens, TotalTokens, LatencyMs, TtftMs \
                 FROM records WHERE id > ? ORDER BY id LIMIT ?",
                vec![Value::Integer(cursor), Value::Integer(limit)],
            )
            .await?;
        if rows.is_empty() {
            return Ok(ScanBlock {
                delta,
                last_id: cursor,
                exhausted: true,
            });
        }
        for row in &rows {
            let id = row.get_i64(0)?;
            cursor = id;
            delta.max_id = delta.max_id.max(id);
            delta.scanned += 1;
            let time_opt = row.get_opt_i64(1)?;
            delta.last_time_ms = time_opt.unwrap_or(0);
            let Some(time_ms) = time_opt else {
                continue;
            };
            delta.max_time_ms = delta.max_time_ms.max(time_ms);
            let Some(day_ms) = local_day_ms(time_ms) else {
                continue;
            };
            let status = row.get_opt_i64(8)?;
            let tokens = (
                row.get_opt_i64(9)?.unwrap_or(0),
                row.get_opt_i64(10)?.unwrap_or(0),
                row.get_opt_i64(11)?.unwrap_or(0),
            );
            let latency = row.get_opt_f64(12)?;
            let ttft = row.get_opt_f64(13)?;
            delta
                .days
                .entry(day_ms)
                .or_default()
                .observe(status, tokens, latency, ttft);

            for (name, column) in [
                ("model", 2),
                ("apikey", 3),
                ("ip", 4),
                ("type", 5),
                ("backend", 6),
                ("client", 7),
            ] {
                let raw = row.get_opt_string(column)?;
                let value = normalize_dim(raw.as_deref());
                delta
                    .dims
                    .entry((name, day_ms, value))
                    .or_default()
                    .observe(status, tokens, latency, ttft);
                if matches!(name, "model" | "ip") {
                    if let Some(raw) = raw.as_deref() {
                        delta.distinct.insert((name, day_ms, raw.to_string()));
                    }
                }
            }
            let status_value = status
                .map(|value| value.to_string())
                .unwrap_or_else(|| "Unknown".to_string());
            delta
                .dims
                .entry(("status", day_ms, status_value))
                .or_default()
                .observe(status, tokens, latency, ttft);

            if let Some(bucket) = histogram_bucket(latency) {
                let entry = delta
                    .hist
                    .entry((day_ms, "latency"))
                    .or_insert_with(|| vec![0; HIST_BUCKETS]);
                entry[bucket as usize] += 1;
            }
            if let Some(bucket) = histogram_bucket(ttft) {
                let entry = delta
                    .hist
                    .entry((day_ms, "ttft"))
                    .or_insert_with(|| vec![0; HIST_BUCKETS]);
                entry[bucket as usize] += 1;
            }
        }
        if (rows.len() as i64) < limit {
            return Ok(ScanBlock {
                delta,
                last_id: cursor,
                exhausted: true,
            });
        }
    }
}

/// 把 `id` 水位之后的新增记录累加进 active 分片的按日汇总。
///
/// 分块执行 + 每块落盘进度 + 单轮时间预算：进程在任意时刻中断（OOM、重启、
/// 内核崩溃），下一轮都从已提交的水位继续，不会退化成"每轮从 0 全量重扫"。
pub(crate) async fn ensure_active(
    audit_path: &Path,
    shard_id: &str,
    store: &AuditStore,
) -> Result<(), DbError> {
    ensure_active_with_limits(audit_path, shard_id, store, MaintenanceLimits::default()).await
}

/// 带限额的 active 汇总补齐（夜间维护任务按配置传入限额）。
pub(crate) async fn ensure_active_with_limits(
    audit_path: &Path,
    shard_id: &str,
    store: &AuditStore,
    limits: MaintenanceLimits,
) -> Result<(), DbError> {
    let db = open_store(audit_path).await?;
    let _lock = acquire_build_lock(audit_path).await?;
    let max_id = max_record_id(store).await?;
    let identity = file_identity(audit_path).await;
    let state = active_state(&db, shard_id).await?;
    let mut last_id = state.as_ref().map(|state| state.last_id).unwrap_or(0);
    let mut max_time_ms = state.as_ref().map(|state| state.max_time_ms).unwrap_or(0);
    let mut rotated = state
        .as_ref()
        .is_some_and(|state| state.identity != identity);
    if !rotated {
        if let Some(state) = state.as_ref() {
            // 文件系统可能复用 inode（overlayfs），此时轮转后 identity 不变；
            // 再比对游标行自身的时间戳，防止把新库当成旧库而漏掉数据。
            if state.last_id > 0 && state.last_time_ms != 0 {
                let cursor_time = store
                    .query(
                        "SELECT TimeMs FROM records WHERE id = ?",
                        vec![Value::Integer(state.last_id)],
                    )
                    .await?
                    .first()
                    .and_then(|row| row.get_opt_i64(0).ok().flatten())
                    .unwrap_or(0);
                rotated = cursor_time != state.last_time_ms;
            }
        }
    }
    let stale_without_state = state.is_none() && shard_rollup_rows(&db, shard_id).await? > 0;
    if rotated || stale_without_state || max_id < last_id {
        clear_shard(&db, shard_id).await?;
        last_id = 0;
        max_time_ms = 0;
    }
    if max_id == last_id {
        return Ok(());
    }
    let deadline = tokio::time::Instant::now() + limits.time_budget;
    let mut scanned = 0_i64;
    loop {
        let block = scan_block(store, last_id, limits.block_rows).await?;
        let exhausted = block.exhausted;
        let cursor = block.last_id;
        // 每一块都提交一次：聚合值与水位在同一个事务里落盘，中断后不会出现
        // "水位前进但数据丢失"或反之。
        max_time_ms = max_time_ms.max(block.delta.max_time_ms);
        apply_deltas(
            &db,
            shard_id,
            &block.delta,
            Progress::Active {
                last_id: cursor,
                max_time_ms,
                last_time_ms: block.delta.last_time_ms,
                identity,
            },
            exhausted,
        )
        .await?;
        scanned += block.delta.scanned;
        last_id = cursor;
        if exhausted {
            info!(shard = shard_id, scanned, "active rollup caught up");
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            // 让出：进度已落盘，下个触发点从这里继续，不会重扫已处理的行。
            warn!(
                shard = shard_id,
                scanned,
                last_id,
                budget_secs = limits.time_budget.as_secs(),
                "active rollup paused at time budget; resumes on next trigger"
            );
            return Ok(());
        }
    }
}

/// 一次块提交要一并落盘的进度。聚合值与进度始终在同一个事务里写入，
/// 因此中断后不会出现"水位前进但聚合丢失"或相反的半截状态。
enum Progress<'a> {
    /// active 分片：水位 + 轮转指纹。
    Active {
        last_id: i64,
        max_time_ms: i64,
        last_time_ms: i64,
        identity: (i64, i64),
    },
    /// 归档分片：构建进度（存在该行即代表 `day_*` 只是部分结果）。
    Build {
        last_id: i64,
        scanned: i64,
        source_path: &'a Path,
        size: i64,
        mtime_ms: i64,
    },
}

async fn apply_deltas(
    db: &Db,
    shard_id: &str,
    delta: &Delta,
    progress: Progress<'_>,
    checkpoint: bool,
) -> Result<(), DbError> {
    let mut days: Vec<i64> = delta.days.keys().copied().collect();
    days.extend(delta.dims.keys().map(|(_, day, _)| *day));
    days.extend(delta.hist.keys().map(|(day, _)| *day));
    days.extend(delta.distinct.iter().map(|(_, day, _)| *day));
    days.sort_unstable();
    days.dedup();

    let conn = db.connect()?;
    conn.execute_batch("BEGIN IMMEDIATE").await?;
    let write = async {
        for day in days {
            let existing = conn
                .query_one(
                    "SELECT rows_all, counted, success, errors, prompt_tokens, completion_tokens, \
                     total_tokens, latency_sum, latency_count, latency_max, ttft_sum, ttft_count \
                     FROM day_agg WHERE shard_id = ? AND day_ms = ?",
                    vec![Value::Text(shard_id.to_string()), Value::Integer(day)],
                )
                .await?;
            let mut acc = existing
                .as_ref()
                .and_then(|row| acc_from_row(row, 0))
                .unwrap_or_default();
            if let Some(add) = delta.days.get(&day) {
                acc.add(add);
            }
            conn.execute(
                "DELETE FROM day_agg WHERE shard_id = ? AND day_ms = ?",
                vec![Value::Text(shard_id.to_string()), Value::Integer(day)],
            )
            .await?;
            if acc.rows_all > 0 {
                let mut params = acc_params(shard_id, day, &acc);
                conn.execute(
                    "INSERT INTO day_agg (shard_id, day_ms, rows_all, counted, success, errors, \
                     prompt_tokens, completion_tokens, total_tokens, latency_sum, latency_count, \
                     latency_max, ttft_sum, ttft_count) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    std::mem::take(&mut params),
                )
                .await?;
            }

            // 只处理本块真正涉及的 (dim, value) 键：分块提交时若按"整天读取
            // 再整体重写"，每块都要重写该日全部维度行，块数一多就是数倍写放大。
            for ((name, delta_day, value), add) in &delta.dims {
                if *delta_day != day {
                    continue;
                }
                let existing = conn
                    .query_one(
                        "SELECT rows_all, counted, success, errors, prompt_tokens, \
                         completion_tokens, total_tokens, latency_sum, latency_count, \
                         latency_max, ttft_sum, ttft_count FROM day_dim \
                         WHERE shard_id = ? AND day_ms = ? AND dim = ? AND value = ?",
                        vec![
                            Value::Text(shard_id.to_string()),
                            Value::Integer(day),
                            Value::Text((*name).to_string()),
                            Value::Text(value.clone()),
                        ],
                    )
                    .await?;
                let mut acc = existing
                    .as_ref()
                    .and_then(|row| acc_from_row(row, 0))
                    .unwrap_or_default();
                acc.add(add);
                conn.execute(
                    "DELETE FROM day_dim WHERE shard_id = ? AND day_ms = ? AND dim = ? AND value = ?",
                    vec![
                        Value::Text(shard_id.to_string()),
                        Value::Integer(day),
                        Value::Text((*name).to_string()),
                        Value::Text(value.clone()),
                    ],
                )
                .await?;
                if acc.rows_all == 0 {
                    continue;
                }
                let mut params = acc_params(shard_id, day, &acc);
                params.push(Value::Text((*name).to_string()));
                params.push(Value::Text(value.clone()));
                conn.execute(
                    "INSERT INTO day_dim (shard_id, day_ms, rows_all, counted, success, errors, \
                     prompt_tokens, completion_tokens, total_tokens, latency_sum, latency_count, \
                     latency_max, ttft_sum, ttft_count, dim, value) \
                     VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    params,
                )
                .await?;
            }

            let mut hist: HashMap<String, Vec<u32>> = HashMap::new();
            for row in conn
                .query(
                    "SELECT kind, buckets FROM day_hist WHERE shard_id = ? AND day_ms = ?",
                    vec![Value::Text(shard_id.to_string()), Value::Integer(day)],
                )
                .await?
            {
                let Some(kind) = row.get_opt_string(0)? else {
                    continue;
                };
                let Some(blob) = row.get_opt_blob(1)? else {
                    continue;
                };
                let mut buckets = vec![0_u32; HIST_BUCKETS];
                if blob.len() == HIST_BUCKETS * 4 {
                    for (index, chunk) in blob.chunks_exact(4).enumerate() {
                        buckets[index] =
                            u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                    }
                }
                hist.insert(kind, buckets);
            }
            for ((delta_day, kind), add) in &delta.hist {
                if *delta_day != day {
                    continue;
                }
                let entry = hist
                    .entry((*kind).to_string())
                    .or_insert_with(|| vec![0; HIST_BUCKETS]);
                for (index, count) in add.iter().enumerate() {
                    entry[index] = entry[index].saturating_add(*count);
                }
            }
            conn.execute(
                "DELETE FROM day_hist WHERE shard_id = ? AND day_ms = ?",
                vec![Value::Text(shard_id.to_string()), Value::Integer(day)],
            )
            .await?;
            for (kind, buckets) in &hist {
                if buckets.iter().all(|count| *count == 0) {
                    continue;
                }
                conn.execute(
                    "INSERT INTO day_hist (shard_id, day_ms, kind, buckets) VALUES (?,?,?,?)",
                    vec![
                        Value::Text(shard_id.to_string()),
                        Value::Integer(day),
                        Value::Text(kind.clone()),
                        Value::Blob(encode_histogram(buckets)),
                    ],
                )
                .await?;
            }

            // 去重集合只增不减：按 key 判断是否已存在即可，不必读取并重写
            // 整天的集合（同样是为了避免分块写放大）。
            for (name, delta_day, value) in &delta.distinct {
                if *delta_day != day {
                    continue;
                }
                let exists = conn
                    .query_one(
                        "SELECT 1 FROM day_distinct WHERE shard_id = ? AND day_ms = ? AND dim = ? \
                         AND value = ?",
                        vec![
                            Value::Text(shard_id.to_string()),
                            Value::Integer(day),
                            Value::Text((*name).to_string()),
                            Value::Text(value.clone()),
                        ],
                    )
                    .await?;
                if exists.is_some() {
                    continue;
                }
                conn.execute(
                    "INSERT INTO day_distinct (shard_id, day_ms, dim, value) VALUES (?,?,?,?)",
                    vec![
                        Value::Text(shard_id.to_string()),
                        Value::Integer(day),
                        Value::Text((*name).to_string()),
                        Value::Text(value.clone()),
                    ],
                )
                .await?;
            }
        }

        match progress {
            Progress::Active {
                last_id,
                max_time_ms,
                last_time_ms,
                identity,
            } => {
                conn.execute(
                    "DELETE FROM active_state WHERE shard_id = ?",
                    vec![Value::Text(shard_id.to_string())],
                )
                .await?;
                conn.execute(
                    "INSERT INTO active_state (shard_id, last_id, max_time_ms, last_time_ms, dev, ino, \
                     updated_at_ms) VALUES (?,?,?,?,?,?,?)",
                    vec![
                        Value::Text(shard_id.to_string()),
                        Value::Integer(last_id),
                        Value::Integer(max_time_ms),
                        Value::Integer(last_time_ms),
                        Value::Integer(identity.0),
                        Value::Integer(identity.1),
                        Value::Integer(now_ms()),
                    ],
                )
                .await?;
            }
            Progress::Build {
                last_id,
                scanned,
                source_path,
                size,
                mtime_ms,
            } => {
                conn.execute(
                    "DELETE FROM build_state WHERE shard_id = ?",
                    vec![Value::Text(shard_id.to_string())],
                )
                .await?;
                conn.execute(
                    "INSERT INTO build_state (shard_id, last_id, scanned, source_path, size, \
                     mtime_ms, updated_at_ms) VALUES (?,?,?,?,?,?,?)",
                    vec![
                        Value::Text(shard_id.to_string()),
                        Value::Integer(last_id),
                        Value::Integer(scanned),
                        Value::Text(source_path.display().to_string()),
                        Value::Integer(size),
                        Value::Integer(mtime_ms),
                        Value::Integer(now_ms()),
                    ],
                )
                .await?;
            }
        }
        Ok::<(), DbError>(())
    }
    .await;
    match write {
        Ok(()) => {
            conn.execute_batch("COMMIT").await?;
            // TRUNCATE checkpoint 在网络文件系统上代价高，分块提交时只在整轮
            // 结束时做一次。
            if checkpoint {
                if let Err(error) = conn
                    .query("PRAGMA wal_checkpoint(TRUNCATE)", Vec::new())
                    .await
                {
                    tracing::debug!(%error, "rollup checkpoint skipped");
                }
            }
            Ok(())
        }
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK").await;
            Err(error)
        }
    }
}

fn acc_from_row(row: &crate::db::engine::Row, offset: usize) -> Option<Acc> {
    Some(Acc {
        rows_all: row.get_opt_i64(offset).ok()?.unwrap_or(0),
        counted: row.get_opt_i64(offset + 1).ok()?.unwrap_or(0),
        success: row.get_opt_i64(offset + 2).ok()?.unwrap_or(0),
        errors: row.get_opt_i64(offset + 3).ok()?.unwrap_or(0),
        prompt_tokens: row.get_opt_i64(offset + 4).ok()?.unwrap_or(0),
        completion_tokens: row.get_opt_i64(offset + 5).ok()?.unwrap_or(0),
        total_tokens: row.get_opt_i64(offset + 6).ok()?.unwrap_or(0),
        latency_sum: row.get_opt_f64(offset + 7).ok()?.unwrap_or(0.0),
        latency_count: row.get_opt_i64(offset + 8).ok()?.unwrap_or(0),
        latency_max: row.get_opt_f64(offset + 9).ok()?.unwrap_or(0.0),
        ttft_sum: row.get_opt_f64(offset + 10).ok()?.unwrap_or(0.0),
        ttft_count: row.get_opt_i64(offset + 11).ok()?.unwrap_or(0),
    })
}

fn merge_blob(target: &mut HashMap<i64, i64>, blob: &[u8]) -> Option<()> {
    if blob.len() != HIST_BUCKETS * 4 {
        return None;
    }
    for (index, chunk) in blob.chunks_exact(4).enumerate() {
        let count = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) as i64;
        if count > 0 {
            *target.entry(index as i64).or_insert(0) += count;
        }
    }
    Some(())
}

fn histogram_bucket(value: Option<f64>) -> Option<i64> {
    let value = value?;
    Some((value.clamp(0.0, HIST_CAP_MS as f64) / HIST_BUCKET_MS as f64) as i64)
}

fn encode_histogram(buckets: &[u32]) -> Vec<u8> {
    let mut blob = Vec::with_capacity(HIST_BUCKETS * 4);
    for value in buckets {
        blob.extend_from_slice(&value.to_le_bytes());
    }
    blob
}

struct BuildInput<'a> {
    audit_path: &'a Path,
    shard_id: &'a str,
    archive_path: &'a Path,
    store: &'a AuditStore,
    min_ms: Option<i64>,
    max_ms: Option<i64>,
}

/// 后台构建入口：失败只记录日志，不影响请求路径。
pub(crate) async fn ensure_for_shard(
    audit_path: PathBuf,
    shard_id: String,
    archive_path: PathBuf,
    store: Arc<AuditStore>,
    min_ms: Option<i64>,
    max_ms: Option<i64>,
) -> Result<(), DbError> {
    ensure(&BuildInput {
        audit_path: &audit_path,
        shard_id: &shard_id,
        archive_path: &archive_path,
        store: &store,
        min_ms,
        max_ms,
    })
    .await
}

async fn ensure(input: &BuildInput<'_>) -> Result<(), DbError> {
    let db = open_store(input.audit_path).await?;
    if valid(
        &db,
        input.shard_id,
        input.archive_path,
        input.min_ms,
        input.max_ms,
    )
    .await
    {
        return Ok(());
    }
    let _lock = acquire_build_lock(input.audit_path).await?;
    if valid(
        &db,
        input.shard_id,
        input.archive_path,
        input.min_ms,
        input.max_ms,
    )
    .await
    {
        return Ok(());
    }
    let started = std::time::Instant::now();
    match build(&db, input).await {
        Ok(BuildOutcome::Complete { rows, days }) => {
            info!(
                shard = input.shard_id,
                rows,
                days,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "archive rollup built"
            );
            Ok(())
        }
        Ok(BuildOutcome::Paused { rows }) => {
            // 不是失败：进度已落盘，下次触发继续。返回 Ok 让调用方不要
            // 把它当成错误重试（重试也只会立刻再撞上时间预算）。
            warn!(
                shard = input.shard_id,
                rows, "archive rollup paused at time budget; resumes on next trigger"
            );
            Ok(())
        }
        Err(error) => {
            warn!(shard = input.shard_id, %error, "archive rollup build failed");
            Err(error)
        }
    }
}

/// 归档分片构建结果。
enum BuildOutcome {
    /// 全部扫描完成，`shard_meta` 已写入（该分片可被查询）。
    Complete { rows: i64, days: i64 },
    /// 达到单轮时间预算，进度已落盘，下次触发从断点续跑。
    Paused { rows: i64 },
}

/// 分块构建归档分片的派生汇总。
///
/// 历史实现的致命问题是"整轮扫描 + 结束时一次性提交"：进程中途被杀（OOM、
/// 重启、内核崩溃）就丢掉全部进度，下一轮从 `id = MIN` 全量重来，形成
/// 12 小时也跑不完的死循环。现在每块都把聚合值与该块的游标一起提交进
/// [`build_state`]，因此：
/// - 任意时刻中断，下一轮从游标继续，已扫描的行不会重扫；
/// - 单块内存有界（`MaintenanceLimits::block_rows`）；
/// - 单轮有界（`MaintenanceLimits::time_budget`），不再长时间占着构建锁。
async fn build(db: &Db, input: &BuildInput<'_>) -> Result<BuildOutcome, DbError> {
    build_with_limits(db, input, MaintenanceLimits::default()).await
}

async fn build_with_limits(
    db: &Db,
    input: &BuildInput<'_>,
    limits: MaintenanceLimits,
) -> Result<BuildOutcome, DbError> {
    let (size, mtime_ms) = file_stamp(input.archive_path)
        .await
        .ok_or_else(|| DbError::Shape("archive disappeared during rollup".to_string()))?;
    // 只有源文件指纹一致才续跑；归档被重写（轮转/重建）时从零开始。
    let resume = match build_progress(db, input.shard_id).await? {
        Some((last_id, scanned, stored_size, stored_mtime))
            if stored_size == size && stored_mtime == mtime_ms =>
        {
            info!(
                shard = input.shard_id,
                last_id, scanned, "archive rollup resuming from checkpoint"
            );
            Some((last_id, scanned))
        }
        _ => None,
    };
    let (mut last_id, mut scanned) = match resume {
        Some(point) => point,
        None => {
            clear_shard(db, input.shard_id).await?;
            (i64::MIN, 0_i64)
        }
    };

    let deadline = tokio::time::Instant::now() + limits.time_budget;
    loop {
        let block = scan_block(input.store, last_id, limits.block_rows).await?;
        let exhausted = block.exhausted;
        last_id = block.last_id;
        scanned += block.delta.scanned;
        apply_deltas(
            db,
            input.shard_id,
            &block.delta,
            Progress::Build {
                last_id,
                scanned,
                source_path: input.archive_path,
                size,
                mtime_ms,
            },
            false,
        )
        .await?;
        if exhausted {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(BuildOutcome::Paused { rows: scanned });
        }
    }

    // 全部扫完才写 `shard_meta`（有效性标记）并清掉进度行：中途的 `day_*`
    // 只是部分结果，不能被 `valid()` 当成可查询的完整汇总。
    let conn = db.connect()?;
    conn.execute_batch("BEGIN IMMEDIATE").await?;
    let write = async {
        conn.execute(
            "DELETE FROM shard_meta WHERE shard_id = ?",
            vec![Value::Text(input.shard_id.to_string())],
        )
        .await?;
        conn.execute(
            "INSERT INTO shard_meta (shard_id, path, size, mtime_ms, row_count, min_ms, max_ms, \
             schema_version, built_at_ms) VALUES (?,?,?,?,?,?,?,?,?)",
            vec![
                Value::Text(input.shard_id.to_string()),
                Value::Text(input.archive_path.display().to_string()),
                Value::Integer(size),
                Value::Integer(mtime_ms),
                Value::Integer(scanned),
                input.min_ms.map(Value::Integer).unwrap_or(Value::Null),
                input.max_ms.map(Value::Integer).unwrap_or(Value::Null),
                Value::Integer(SCHEMA_VERSION),
                Value::Integer(now_ms()),
            ],
        )
        .await?;
        conn.execute(
            "DELETE FROM build_state WHERE shard_id = ?",
            vec![Value::Text(input.shard_id.to_string())],
        )
        .await?;
        Ok::<(), DbError>(())
    }
    .await;
    match write {
        Ok(()) => conn.execute_batch("COMMIT").await?,
        Err(error) => {
            let _ = conn.execute_batch("ROLLBACK").await;
            return Err(error);
        }
    }
    // 构建完成后把 WAL 合并回主文件：派生库仍可安全删除，但备份/巡检时
    // 不应只剩一个 4KB 的空壳。失败只记录日志，不影响已提交的数据。
    if let Err(error) = conn
        .query("PRAGMA wal_checkpoint(TRUNCATE)", Vec::new())
        .await
    {
        tracing::debug!(%error, "rollup checkpoint skipped");
    }
    let days = conn
        .query_one(
            "SELECT COUNT(*) FROM day_agg WHERE shard_id = ?",
            vec![Value::Text(input.shard_id.to_string())],
        )
        .await?
        .and_then(|row| row.get_opt_i64(0).ok().flatten())
        .unwrap_or(0);
    Ok(BuildOutcome::Complete {
        rows: scanned,
        days,
    })
}

/// 读取归档分片的构建进度；没有则返回 `None`。
async fn build_progress(db: &Db, shard_id: &str) -> Result<Option<(i64, i64, i64, i64)>, DbError> {
    let conn = db.connect()?;
    let row = conn
        .query_one(
            "SELECT last_id, scanned, size, mtime_ms FROM build_state WHERE shard_id = ?",
            vec![Value::Text(shard_id.to_string())],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some((
        row.get_i64(0)?,
        row.get_opt_i64(1)?.unwrap_or(0),
        row.get_opt_i64(2)?.unwrap_or(0),
        row.get_opt_i64(3)?.unwrap_or(0),
    )))
}

fn acc_params(shard_id: &str, day_ms: i64, acc: &Acc) -> Vec<Value> {
    vec![
        Value::Text(shard_id.to_string()),
        Value::Integer(day_ms),
        Value::Integer(acc.rows_all),
        Value::Integer(acc.counted),
        Value::Integer(acc.success),
        Value::Integer(acc.errors),
        Value::Integer(acc.prompt_tokens),
        Value::Integer(acc.completion_tokens),
        Value::Integer(acc.total_tokens),
        Value::Real(acc.latency_sum),
        Value::Integer(acc.latency_count),
        Value::Real(acc.latency_max),
        Value::Real(acc.ttft_sum),
        Value::Integer(acc.ttft_count),
    ]
}

fn normalize_dim(value: Option<&str>) -> String {
    match value {
        Some(value) if !value.is_empty() => value.to_string(),
        _ => "Unknown".to_string(),
    }
}

/// 删除某个分片的汇总（归档被移除时调用）。
#[allow(dead_code)]
pub(crate) async fn forget(audit_path: &Path, shard_id: &str) -> Result<(), DbError> {
    let db = open_store(audit_path).await?;
    let conn = db.connect()?;
    for suffix in [
        "day_agg",
        "day_dim",
        "day_hist",
        "day_distinct",
        "shard_meta",
        "build_state",
    ] {
        conn.execute(
            &format!("DELETE FROM {suffix} WHERE shard_id = ?"),
            vec![Value::Text(shard_id.to_string())],
        )
        .await?;
    }
    let _ = conn
        .query("PRAGMA wal_checkpoint(TRUNCATE)", Vec::new())
        .await;
    Ok(())
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
