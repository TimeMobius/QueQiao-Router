//! 跨月归档分片注册表。
//!
//! 月度轮转会把 active 的 `record.db` 归档为同目录下的
//! `record_YYYYMM.db`（同名冲突时追加 `_<unix秒>` 后缀）。本模块以只读连接
//! 懒加载这些归档文件，并按数据的真实时间范围（`MIN/MAX(TimeMs)`）而非文件名
//! 月份来路由查询，从而支持跨月检索。
//!
//! 旧归档可能不带 `TimeMs` 列（`user_version=0` 的遗留库），扫描时应记录告警并
//! 跳过，绝不能因此 panic 或影响 active 库的正常服务。

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

use crate::db::engine::DbError;
use crate::db::store::AuditStore;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock, Semaphore};
use tracing::{info, warn};

/// active 分片在查询层使用的固定标识。
pub const ACTIVE_SHARD: &str = "active";

/// 归档扫描/迁移的并发上限。各归档是独立文件与独立事务，可并行；但在 NFS 上
/// 并发过高会争抢 I/O，故取较小值。
const ARCHIVE_SCAN_CONCURRENCY: usize = 3;

/// 单个归档分片及其只读连接池。
pub struct ArchiveShard {
    /// 文件名去扩展名，例如 `record_202608`。
    pub id: String,
    pub path: PathBuf,
    /// 该分片内 `TimeMs` 的最小值；空表为 None。
    pub min_ms: Option<i64>,
    /// 该分片内 `TimeMs` 的最大值；空表为 None。
    pub max_ms: Option<i64>,
    pub store: Arc<AuditStore>,
}

/// 归档分片注册表；扫描结果缓存于内存，避免每次查询都重新打开连接。
pub struct ArchiveRegistry {
    active_path: PathBuf,
    dir: PathBuf,
    shards: RwLock<HashMap<String, Arc<ArchiveShard>>>,
    /// 串行化扫描；保证同一遗留归档不会被并发迁移两次。
    scan_lock: Mutex<()>,
    /// 本次进程内无法登记的归档名；扫描时跳过，避免每次查询都重复打开失败文件。
    failed: Mutex<HashSet<String>>,
    skipped: Mutex<usize>,
}

impl ArchiveRegistry {
    /// 以 active 数据库路径构造注册表；归档目录取 active 文件所在目录。
    pub fn new(active_path: PathBuf) -> Self {
        let dir = active_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        Self {
            active_path,
            dir,
            shards: RwLock::new(HashMap::new()),
            scan_lock: Mutex::new(()),
            failed: Mutex::new(HashSet::new()),
            skipped: Mutex::new(0),
        }
    }

    /// 扫描归档目录，把尚未缓存的合法分片登记进来。
    ///
    /// 各归档是独立文件与独立事务，因此并行处理（并发受限）；任何单个文件的错误
    /// 都只会记录告警并继续，绝不影响整体检索。`scan_lock` 仍串行化扫描本身，
    /// 防止并发扫描导致同一遗留归档被迁移两次。
    pub async fn ensure_scanned(&self) {
        let _guard = self.scan_lock.lock().await;

        // 目录枚举在 NFS 上是同步 RPC，放到阻塞线程池，避免卡住 tokio worker。
        let read_result = {
            let dir = self.dir.clone();
            tokio::task::spawn_blocking(move || -> Vec<PathBuf> {
                match std::fs::read_dir(&dir) {
                    Ok(entries) => entries.flatten().map(|entry| entry.path()).collect(),
                    Err(error) => {
                        warn!(
                            "archive scan: read_dir '{}' failed: {}",
                            dir.display(),
                            error
                        );
                        Vec::new()
                    }
                }
            })
            .await
            .unwrap_or_default()
        };

        let mut archive_stems: HashSet<String> = HashSet::new();
        let mut pending: Vec<(String, PathBuf)> = Vec::new();
        for path in read_result {
            if path == self.active_path {
                continue;
            }
            let Some(stem) = archive_stem_for_path(&path) else {
                continue;
            };
            archive_stems.insert(stem.to_string());
            if self.shards.read().await.contains_key(stem) {
                continue;
            }
            if self.failed.lock().await.contains(stem) {
                continue;
            }
            pending.push((stem.to_string(), path));
        }
        if pending.is_empty() {
            self.update_skipped_count(&archive_stems).await;
            return;
        }

        let sem = Arc::new(Semaphore::new(ARCHIVE_SCAN_CONCURRENCY));
        let migration_disabled = legacy_migration_disabled();
        let mut tasks = Vec::with_capacity(pending.len());
        for (stem, path) in pending {
            let sem = sem.clone();
            tasks.push(tokio::spawn(async move {
                let _permit = sem.acquire().await;
                let mut notices: Vec<String> = Vec::new();
                let (opened, transient, quarantine) = match open_archive_shard(&path, &stem).await {
                    Ok(Some(shard)) => (Some(shard), false, false),
                    Ok(None) => {
                        if migration_disabled {
                            (None, false, false)
                        } else {
                            Self::migrate_and_reopen(&path, &stem, &mut notices).await
                        }
                    }
                    Err(e) => {
                        // 闸门饱和 / 连接池超时只是「稍后再来」，不能当成库坏了：
                        // 误判会把这个分片写进 failed 集合并隔离改名。
                        let transient = e.is_transient();
                        notices.push(format!(
                            "archive shard '{}' open failed: {}",
                            path.display(),
                            e
                        ));
                        (None, transient, !transient)
                    }
                };
                (stem, path, opened, notices, quarantine, transient)
            }));
        }

        let results = futures::future::join_all(tasks).await;
        let mut completed: Vec<(
            String,
            PathBuf,
            Option<ArchiveShard>,
            Vec<String>,
            bool,
            bool,
        )> = Vec::new();
        for result in results {
            match result {
                Ok(item) => completed.push(item),
                Err(e) => warn!("archive scan task failed: {}", e),
            }
        }
        // 按文件名排序后统一登记，保证日志与登记顺序稳定（不受目录遍历顺序影响）。
        completed.sort_by(|a, b| a.0.cmp(&b.0));
        for (stem, path, shard, notices, quarantine, transient) in completed {
            if shard.is_none() && !transient {
                self.failed.lock().await.insert(stem.clone());
            }
            for notice in notices {
                warn!("{}", notice);
            }
            if let Some(shard) = shard {
                self.register_shard(&stem, shard).await;
            } else if quarantine {
                match crate::db::quarantine_database(&path) {
                    Ok(quarantined) => {
                        archive_stems.remove(&stem);
                        warn!(
                            "Failed archive quarantined: '{}' -> '{}'",
                            path.display(),
                            quarantined.display()
                        );
                    }
                    Err(error) => warn!(
                        "Failed archive quarantine failed for '{}': {}",
                        path.display(),
                        error
                    ),
                }
            }
        }
        self.update_skipped_count(&archive_stems).await;
    }

    async fn update_skipped_count(&self, archive_stems: &HashSet<String>) {
        let registered: HashSet<String> = self.shards.read().await.keys().cloned().collect();
        let skipped = archive_stems
            .iter()
            .filter(|stem| !registered.contains(*stem))
            .count();
        *self.skipped.lock().await = skipped;
    }

    /// 迁移一个遗留归档后重新打开；失败或仍缺 `TimeMs` 时返回 `None` 并追加告警。
    async fn migrate_and_reopen(
        path: &Path,
        stem: &str,
        notices: &mut Vec<String>,
    ) -> (Option<ArchiveShard>, bool, bool) {
        // 迁移内部既会建库也会写库（写入自己会过闸门），这里不再套一层名额，
        // 避免同一任务嵌套获取；迁移本身是低频一次性动作。
        if let Err(e) = crate::db::migrate::migrate_path_to_v8(path).await {
            let busy = e.is_transient();
            notices.push(format!(
                "Legacy archive migration failed for '{}': {}",
                path.display(),
                e
            ));
            return (None, busy, false);
        }
        match open_archive_shard(path, stem).await {
            Ok(Some(shard)) => {
                if let Err(e) = crate::db::migrate::remove_sidecars(path) {
                    notices.push(format!(
                        "archive sidecar cleanup failed for '{}': {}",
                        path.display(),
                        e
                    ));
                }
                (Some(shard), false, false)
            }
            Ok(None) => {
                notices.push(format!(
                    "Archive '{}' still lacks TimeMs after migration; skipping",
                    path.display()
                ));
                (None, false, false)
            }
            Err(e) => {
                let busy = e.is_transient();
                notices.push(format!(
                    "archive shard '{}' open failed: {}",
                    path.display(),
                    e
                ));
                (None, busy, false)
            }
        }
    }

    /// 登记一个已打开的分片（调用方不得持有 `shards` 锁）。
    async fn register_shard(&self, stem: &str, shard: ArchiveShard) {
        info!(
            "Archive shard registered: {} (TimeMs {:?}..{:?})",
            shard.id, shard.min_ms, shard.max_ms
        );
        let audit_path = self.active_path.clone();
        let shard_id = stem.to_string();
        let path = shard.path.clone();
        let store = shard.store.clone();
        let (min_ms, max_ms) = (shard.min_ms, shard.max_ms);
        self.shards
            .write()
            .await
            .insert(stem.to_string(), Arc::new(shard));
        tokio::spawn(async move {
            if let Err(error) = crate::db::aggregate::ensure_for_shard(
                audit_path, shard_id, path, store, min_ms, max_ms,
            )
            .await
            {
                warn!(%error, "archive rollup build skipped");
            }
        });
    }

    /// 返回时间范围与 `[from_ms, to_ms]` 相交的归档分片。
    ///
    /// 两者都为 None 时返回空（仅查询 active）；这保证了默认行为不变。
    /// 分片按数据实际边界过滤，缺失边界的空分片一律排除。
    pub async fn candidates(
        &self,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
    ) -> Vec<Arc<ArchiveShard>> {
        if from_ms.is_none() && to_ms.is_none() {
            return Vec::new();
        }
        self.ensure_scanned().await;

        let lo = from_ms.unwrap_or(i64::MIN);
        let hi = to_ms.unwrap_or(i64::MAX);
        let shards = self.shards.read().await;
        shards
            .values()
            .filter(|s| match (s.min_ms, s.max_ms) {
                (Some(min), Some(max)) => max >= lo && min <= hi,
                _ => false,
            })
            .cloned()
            .collect()
    }

    /// 按分片 id 精确取出一个归档分片。
    pub async fn get(&self, id: &str) -> Option<Arc<ArchiveShard>> {
        self.ensure_scanned().await;
        self.shards.read().await.get(id).cloned()
    }

    /// 返回全部已登记的归档分片（用于详情按 id 跨归档检索）。
    pub async fn all_shards(&self) -> Vec<Arc<ArchiveShard>> {
        self.ensure_scanned().await;
        self.shards.read().await.values().cloned().collect()
    }

    pub async fn skipped_count(&self) -> usize {
        *self.skipped.lock().await
    }
}

/// 解析归档文件名主干，返回 `YYYYMM`；格式非法或月份越界返回 None。
///
/// 接受 `record_202608` 与 `record_202608_1789639720` 两种形式；
/// 拒绝 `record_202613`（月份非法）、`record_20260`（位数不足）、
/// `whatever`（前缀不符）、`record_202608_x`（后缀非数字）。
fn parse_archive_stem(stem: &str) -> Option<i32> {
    let rest = stem.strip_prefix("record_")?;
    let (month_part, suffix) = match rest.split_once('_') {
        Some((month, tail)) => (month, Some(tail)),
        None => (rest, None),
    };

    if month_part.len() != 6 || !month_part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    if let Some(tail) = suffix {
        if tail.is_empty() || !tail.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
    }

    let yyyymm: i32 = month_part.parse().ok()?;
    let month = yyyymm % 100;
    if !(1..=12).contains(&month) {
        return None;
    }
    Some(yyyymm)
}

fn archive_stem_for_path(path: &Path) -> Option<&str> {
    if path.extension().and_then(|extension| extension.to_str()) != Some("db") {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    parse_archive_stem(stem)?;
    Some(stem)
}

/// 以只读方式打开归档；缺少 `TimeMs` 的遗留库返回 `Ok(None)` 并告警。
async fn open_archive_shard(path: &Path, id: &str) -> Result<Option<ArchiveShard>, DbError> {
    let Some(store) = open_archive_store(path).await? else {
        return Ok(None);
    };

    // 建库/建连已结束，下面两条查询各自走 `AuditStore` 的闸门。
    let columns = store
        .query("PRAGMA table_info(records)", Vec::new())
        .await?;
    let has_time_ms = columns
        .iter()
        .any(|row| row.get_opt_str(1).ok().flatten() == Some("TimeMs"));
    if !has_time_ms {
        warn!(
            "Legacy archive without TimeMs column detected: {}",
            path.display()
        );
        return Ok(None);
    }

    let bounds = store
        .query_one("SELECT MIN(TimeMs), MAX(TimeMs) FROM records", Vec::new())
        .await?;
    let (min_ms, max_ms) = match bounds {
        Some(row) => (row.get_opt_i64(0)?, row.get_opt_i64(1)?),
        None => (None, None),
    };

    Ok(Some(ArchiveShard {
        id: id.to_string(),
        path: path.to_path_buf(),
        min_ms,
        max_ms,
        store,
    }))
}

/// 归档库的打开本体：遗留 journal 恢复 + schema 探测 + 建连。
///
/// 整段占一个全局在飞名额：`Db::open` 与 `db.connect()` 是这条路径上最贵的
/// IO（NFS 上带 FTS 的库建连要重扫索引目录），不能绕过闸门。
async fn open_archive_store(path: &Path) -> Result<Option<Arc<AuditStore>>, DbError> {
    let _permit = crate::db::gate::acquire().await?;

    let journal_path = PathBuf::from(format!("{}-journal", path.display()));
    // 存在性检查与 journal 清理都是 NFS 同步 RPC，统一放到阻塞线程池。
    let has_journal = {
        let probe = journal_path.clone();
        tokio::task::spawn_blocking(move || probe.exists())
            .await
            .unwrap_or(false)
    };
    if has_journal {
        // Legacy archives can carry a hot rollback journal. A writable open is
        // required on NFS to replay it; keep this on sqlx because the recovery
        // semantics (and journal removal) are part of the legacy format.
        let options = SqliteConnectOptions::new()
            .filename(path)
            .read_only(false)
            .create_if_missing(false);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await
            .map_err(crate::db::map_sqlx_error)?;
        let recovery = async {
            let mut connection = pool.acquire().await.map_err(crate::db::map_sqlx_error)?;
            sqlx::query("BEGIN IMMEDIATE")
                .execute(&mut *connection)
                .await
                .map_err(crate::db::map_sqlx_error)?;
            sqlx::query("SELECT 1 FROM sqlite_master LIMIT 1")
                .fetch_optional(&mut *connection)
                .await
                .map_err(crate::db::map_sqlx_error)?;
            let journal_exists = {
                let probe = journal_path.clone();
                tokio::task::spawn_blocking(move || probe.exists())
                    .await
                    .unwrap_or(false)
            };
            if journal_exists {
                let removal_path = journal_path.clone();
                tokio::task::spawn_blocking(move || std::fs::remove_file(&removal_path))
                    .await
                    .map_err(|error| {
                        DbError::Shape(format!("archive journal cleanup task failed: {error}"))
                    })?
                    .map_err(|error| {
                        DbError::Shape(format!(
                            "archive rollback journal cleanup failed for '{}': {error}",
                            journal_path.display()
                        ))
                    })?;
            }
            sqlx::query("ROLLBACK")
                .execute(&mut *connection)
                .await
                .map_err(crate::db::map_sqlx_error)?;
            Ok::<(), DbError>(())
        }
        .await;
        pool.close().await;
        recovery?;
    }

    match crate::db::store::probe_schema(path).await? {
        crate::db::store::SchemaKind::V8 => {}
        crate::db::store::SchemaKind::Newer(version) => {
            return Err(DbError::Shape(format!(
                "archive schema v{version} is newer than this binary"
            )))
        }
        crate::db::store::SchemaKind::V7 | crate::db::store::SchemaKind::Legacy => return Ok(None),
        crate::db::store::SchemaKind::Empty => return Ok(None),
        crate::db::store::SchemaKind::Unknown => {
            return Err(DbError::Shape("unrecognized archive schema".to_string()))
        }
    }

    let store = AuditStore::open(path, true, Duration::from_secs(5)).await?;
    Ok(Some(store))
}

/// 是否通过 `ARCHIVE_LEGACY_MIGRATION=skip` 禁用遗留归档就地迁移。
fn legacy_migration_disabled() -> bool {
    std::env::var("ARCHIVE_LEGACY_MIGRATION")
        .map(|v| v.eq_ignore_ascii_case("skip"))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::{archive_stem_for_path, parse_archive_stem, ArchiveRegistry};
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
    use std::path::Path;
    #[cfg(unix)]
    use std::process::Command;
    use std::str::FromStr;

    #[test]
    fn parses_valid_archive_stems() {
        assert_eq!(parse_archive_stem("record_202608"), Some(202608));
        assert_eq!(parse_archive_stem("record_202608_1789639720"), Some(202608));
        assert_eq!(parse_archive_stem("record_202601"), Some(202601));
        assert_eq!(parse_archive_stem("record_202612"), Some(202612));
    }

    #[test]
    fn rejects_invalid_archive_stems() {
        assert_eq!(parse_archive_stem("record_202613"), None);
        assert_eq!(parse_archive_stem("record_202600"), None);
        assert_eq!(parse_archive_stem("record_20260"), None);
        assert_eq!(parse_archive_stem("whatever"), None);
        assert_eq!(parse_archive_stem("record_202608_x"), None);
        assert_eq!(parse_archive_stem("record_20260a"), None);
        assert_eq!(parse_archive_stem("record_"), None);
    }

    #[test]
    fn accepts_only_database_archive_files() {
        assert_eq!(
            archive_stem_for_path(Path::new("record_202608.db")),
            Some("record_202608")
        );
        assert_eq!(
            archive_stem_for_path(Path::new("record_202608.db.bak")),
            None
        );
        assert_eq!(
            archive_stem_for_path(Path::new("record_202608.db-journal")),
            None
        );
        assert_eq!(
            archive_stem_for_path(Path::new("record_202608.db-wal")),
            None
        );
        assert_eq!(
            archive_stem_for_path(Path::new("record_202608.db-shm")),
            None
        );
    }

    #[test]
    fn quarantines_failed_database_as_bak() {
        let dir = temp_dir("quarantine");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("record_202608.db");
        std::fs::write(&path, b"not a database").unwrap();

        let quarantined = crate::db::quarantine_database(&path).unwrap();

        assert_eq!(quarantined, dir.join("record_202608.db.bak"));
        assert!(!path.exists());
        assert!(quarantined.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        std::env::temp_dir().join(format!(
            "qq_archive_{}_{}_{}",
            std::process::id(),
            tag,
            nanos
        ))
    }

    #[tokio::test]
    async fn quarantines_unreadable_archive_during_scan() {
        let dir = temp_dir("scan_quarantine");
        std::fs::create_dir_all(&dir).unwrap();
        let active = dir.join("record.db");
        let archive = dir.join("record_202603.db");
        std::fs::write(&archive, b"not a sqlite database").unwrap();

        let registry = ArchiveRegistry::new(active);
        registry.ensure_scanned().await;
        registry.ensure_scanned().await;

        assert!(!archive.exists());
        assert!(dir.join("record_202603.db.bak").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn migrates_legacy_archive_with_hot_journal() {
        let dir = temp_dir("hot_journal");
        std::fs::create_dir_all(&dir).unwrap();
        let archive = dir.join("record_202603.db");
        let url = format!("sqlite:{}", archive.display());
        let options = SqliteConnectOptions::from_str(&url)
            .unwrap()
            .create_if_missing(true);
        let pool = SqlitePool::connect_with(options).await.unwrap();
        sqlx::query(
            "CREATE TABLE records (\
                id INTEGER PRIMARY KEY AUTOINCREMENT, Time TEXT, IP TEXT, Model TEXT, Type TEXT, \
                CompletionTokens INTEGER, PromptTokens INTEGER, TotalTokens INTEGER, Tool BOOLEAN, \
                Multimodal BOOLEAN, Headers TEXT, Request TEXT, Response TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "db::archive::tests::leave_hot_journal_child",
                "--nocapture",
            ])
            .env("QQ_HOT_JOURNAL_DB", &archive)
            .status()
            .unwrap();

        assert!(!child.success());
        assert!(Path::new(&format!("{}-journal", archive.display())).exists());

        let registry = ArchiveRegistry::new(dir.join("record.db"));
        registry.ensure_scanned().await;

        assert!(archive.exists());
        assert!(dir.join("record_202603.db.bak").exists());
        assert!(!Path::new(&format!("{}-journal", archive.display())).exists());
        let shard = registry.get("record_202603").await;
        assert!(shard.is_some());
        let recovered_rows = shard
            .as_ref()
            .expect("archive should be registered")
            .store
            .query_one("SELECT COUNT(*) FROM records", Vec::new())
            .await
            .unwrap()
            .unwrap()
            .get_i64(0)
            .unwrap();
        assert_eq!(recovered_rows, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn leave_hot_journal_child() {
        let Ok(path) = std::env::var("QQ_HOT_JOURNAL_DB") else {
            return;
        };
        let options = SqliteConnectOptions::from_str(&path)
            .unwrap()
            .create_if_missing(false);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let pool = SqlitePool::connect_with(options).await.unwrap();
            let mut tx = pool.begin().await.unwrap();
            sqlx::query(
                "INSERT INTO records (Time, Type, Request, Response) \
                 VALUES ('2026-03-15 10:00:00.000000', 'chat.completions', '{}', '{}')",
            )
            .execute(&mut *tx)
            .await
            .unwrap();
            let _ = Command::new("kill")
                .args(["-KILL", &std::process::id().to_string()])
                .status();
        });
    }

    #[tokio::test]
    async fn retries_locked_legacy_archive_after_lock_is_released() {
        let dir = temp_dir("locked_migration");
        std::fs::create_dir_all(&dir).unwrap();
        let archive = dir.join("record_202603.db");
        let url = format!("sqlite:{}", archive.display());
        let options = SqliteConnectOptions::from_str(&url)
            .unwrap()
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE records (\
                id INTEGER PRIMARY KEY AUTOINCREMENT, Time TEXT, IP TEXT, Model TEXT, Type TEXT, \
                CompletionTokens INTEGER, PromptTokens INTEGER, TotalTokens INTEGER, Tool BOOLEAN, \
                Multimodal BOOLEAN, Headers TEXT, Request TEXT, Response TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO records (Time, Type, Request, Response) \
             VALUES ('2026-03-15 10:00:00.000000', 'chat.completions', '{}', '{}')",
        )
        .execute(&mut *transaction)
        .await
        .unwrap();
        let journal = std::path::PathBuf::from(format!("{}-journal", archive.display()));
        let journal_before_scan = std::fs::read(&journal).unwrap();

        let registry = ArchiveRegistry::new(dir.join("record.db"));
        registry.ensure_scanned().await;

        assert!(archive.exists());
        assert_eq!(std::fs::read(&journal).unwrap(), journal_before_scan);
        assert!(!dir.join("record_202603.db.bak").exists());
        assert_eq!(registry.skipped_count().await, 1);
        assert!(!registry.failed.lock().await.contains("record_202603"));

        transaction.rollback().await.unwrap();
        #[cfg(windows)]
        {
            // SQLite keeps a non-delete-sharing file handle even after
            // rollback. The archive must stay retryable until it closes.
            let before = std::fs::read(&archive).unwrap();
            registry.ensure_scanned().await;
            assert_eq!(registry.skipped_count().await, 1);
            assert!(!registry.failed.lock().await.contains("record_202603"));
            assert_eq!(std::fs::read(&archive).unwrap(), before);
            assert!(!dir.join("record_202603.db.bak").exists());
            pool.close().await;
        }
        registry.ensure_scanned().await;

        assert_eq!(registry.skipped_count().await, 0);
        assert!(registry.get("record_202603").await.is_some());

        #[cfg(not(windows))]
        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn migrates_legacy_archive_and_registers_shard() {
        let dir = temp_dir("migrate");
        std::fs::create_dir_all(&dir).unwrap();
        let archive_path = dir.join("record_202603.db");
        let url = format!("sqlite:{}", archive_path.display());

        // 建立 12 列、user_version=0 的遗留库并写入一行带完整请求/响应 JSON 的明文记录。
        let options = SqliteConnectOptions::from_str(&url)
            .unwrap()
            .create_if_missing(true);
        let rw = SqlitePool::connect_with(options).await.unwrap();
        sqlx::query(
            "CREATE TABLE records (\
                id INTEGER PRIMARY KEY AUTOINCREMENT, Time TEXT, IP TEXT, Model TEXT, Type TEXT, \
                CompletionTokens INTEGER, PromptTokens INTEGER, TotalTokens INTEGER, Tool BOOLEAN, \
                Multimodal BOOLEAN, Headers TEXT, Request TEXT, Response TEXT)",
        )
        .execute(&rw)
        .await
        .unwrap();
        let request_json =
            r#"{"model":"test-model","messages":[{"role":"user","content":"hello world"}]}"#;
        let response_json = r#"{"choices":[{"message":{"role":"assistant","content":"hi there"},"finish_reason":"stop"}]}"#;
        sqlx::query(
            "INSERT INTO records (Time, IP, Model, Type, CompletionTokens, PromptTokens, TotalTokens, \
             Tool, Multimodal, Headers, Request, Response) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind("2026-03-15 10:00:00.000000")
        .bind("127.0.0.1")
        .bind("test-model")
        .bind("chat.completions")
        .bind(2i64)
        .bind(5i64)
        .bind(7i64)
        .bind(0i64)
        .bind(0i64)
        .bind(r#"{"User-Agent":"curl/8.4.0"}"#)
        .bind(request_json)
        .bind(response_json)
        .execute(&rw)
        .await
        .unwrap();
        sqlx::query("PRAGMA user_version = 0")
            .execute(&rw)
            .await
            .unwrap();

        crate::db::legacy::migrate_archive(&rw).await.unwrap();
        crate::db::legacy::migrate_archive(&rw).await.unwrap();
        rw.close().await;

        let options = SqliteConnectOptions::from_str(&url)
            .unwrap()
            .create_if_missing(false);
        let rw = SqlitePool::connect_with(options).await.unwrap();
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&rw)
            .await
            .unwrap();
        assert_eq!(version, 7);

        let expected =
            crate::db::rotation::parse_local_time_ms("2026-03-15 10:00:00.000000").unwrap();
        let (time_ms, prompt, request_tail, answer, finish_reason, endpoint, user_agent): (
            Option<i64>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = sqlx::query_as(
            "SELECT TimeMs, Prompt, RequestTail, Answer, FinishReason, Endpoint, UserAgent \
                 FROM records WHERE id = 1",
        )
        .fetch_one(&rw)
        .await
        .unwrap();
        assert_eq!(time_ms, Some(expected));
        // 与 V2 提取管线一致：Prompt 取最后一条 user 消息，Answer 取响应内容。
        assert_eq!(prompt.as_deref(), Some("hello world"));
        assert_eq!(request_tail.as_deref(), Some("hello world"));
        assert_eq!(answer.as_deref(), Some("hi there"));
        assert_eq!(finish_reason.as_deref(), Some("stop"));
        assert_eq!(endpoint.as_deref(), Some("chat/completions"));
        assert_eq!(user_agent.as_deref(), Some("curl/8.4.0"));

        // 完整正文应压缩进 payloads 并可通过 records.payload_id 关联回放。
        let rec_payload_id: i64 = sqlx::query_scalar("SELECT payload_id FROM records WHERE id = 1")
            .fetch_one(&rw)
            .await
            .unwrap();
        assert_eq!(rec_payload_id, 1);
        let (record_id, codec): (i64, String) =
            sqlx::query_as("SELECT record_id, codec FROM payloads WHERE record_id = 1")
                .fetch_one(&rw)
                .await
                .unwrap();
        assert_eq!(record_id, 1);
        assert_eq!(codec, "zstd");
        let (dict_id, blob): (Option<String>, Vec<u8>) =
            sqlx::query_as("SELECT dict_id, request FROM payloads WHERE record_id = 1")
                .fetch_one(&rw)
                .await
                .unwrap();
        let restored = crate::db::payload::decompress(&codec, dict_id.as_deref(), &blob).unwrap();
        assert_eq!(std::str::from_utf8(&restored).unwrap(), request_json);

        // 遗留明文列已删除。
        let columns: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('records')")
                .fetch_all(&rw)
                .await
                .unwrap();
        assert!(
            !columns
                .iter()
                .any(|c| matches!(c.as_str(), "Request" | "Response" | "Headers")),
            "legacy plaintext columns should be dropped, got {columns:?}"
        );

        let bounds: (Option<i64>, Option<i64>) =
            sqlx::query_as("SELECT MIN(TimeMs), MAX(TimeMs) FROM records")
                .fetch_one(&rw)
                .await
                .unwrap();
        assert_eq!(bounds, (Some(expected), Some(expected)));
        rw.close().await;

        // 注册表扫描后应能取到带时间边界的现代分片。
        let registry = ArchiveRegistry::new(dir.join("record.db"));
        registry.ensure_scanned().await;
        let shard = registry
            .get("record_202603")
            .await
            .expect("shard registered");
        assert_eq!(shard.min_ms, Some(expected));
        assert_eq!(shard.max_ms, Some(expected));

        std::fs::remove_dir_all(&dir).ok();
    }
}
