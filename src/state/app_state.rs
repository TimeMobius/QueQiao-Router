use crate::client::client_manager::ClientManager;
use crate::config::config_manager::ConfigManager;
use crate::db::maintenance;
use crate::db::standby::{AuditReason, AuditStatus, LockOwner};
use crate::db::store::AuditStore;
use crate::db::writer::AuditWriter;
use crate::services::dispatcher::DispatcherService;
use crate::services::models_cache::ModelsCache;
use chrono::Local;
use std::sync::atomic::{AtomicI32, AtomicI64};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};

pub struct AppState {
    pub config_manager: Arc<ConfigManager>,
    pub client_manager: Arc<ClientManager>,
    pub dispatcher_service: DispatcherService,
    /// Active audit database; `None` while this node is a standby that has not
    /// acquired the audit file lock yet. Rotation swaps the `Arc`; writers hold
    /// the read guard for the duration of a write so rotation cannot rename
    /// mid-write.
    pub db: RwLock<Option<Arc<AuditStore>>>,
    pub audit_writer: Arc<AuditWriter>,
    /// 审计库的锁定/接管状态，供 `/health` 报告。写入点只有三个：启动抢锁
    /// 失败、standby 重试失败、接管成功。`attached` / `broken` 不存字段，
    /// 由读取方结合 `db` 与 writer 的标志推导，避免状态漂移。
    pub audit_status: RwLock<AuditStatus>,
    /// 月度轮转窗口的起点，`None` = 不在轮转。用 `std::sync::Mutex` 而不是
    /// tokio 的：进入/离开轮转与 `/health` 读快照时各持有一瞬，中间不跨 await。
    /// 有它才能把「计划内轮转」和「轮转失败后的 broken」分开。
    rotation_started: StdMutex<Option<Instant>>,
    pub db_rotation_lock: Mutex<()>,
    /// Dedicated thread for heavy, schedulable DB maintenance (nightly rollup,
    /// FTS `OPTIMIZE INDEX`). Keeps blocking filesystem I/O off the tokio
    /// workers that serve requests. See [`crate::db::maintenance`].
    pub db_maintenance: maintenance::Worker,
    pub models_cache: ModelsCache,
    pub archive_registry: Arc<crate::db::archive::ArchiveRegistry>,
    pub active_yyyymm: AtomicI32,
    pub next_month_boundary_ms: AtomicI64,
}

impl AppState {
    pub fn new(
        config_manager: Arc<ConfigManager>,
        client_manager: Arc<ClientManager>,
        db: Option<Arc<AuditStore>>,
        audit_writer: Arc<AuditWriter>,
    ) -> Self {
        let dispatcher_service =
            DispatcherService::new(config_manager.clone(), client_manager.clone());
        let current = crate::db::rotation::yyyymm(Local::now());
        let archive_registry = Arc::new(crate::db::archive::ArchiveRegistry::new(
            crate::db::resolve_db_path(),
        ));
        let audit_status = if db.is_some() {
            AuditStatus {
                lock: LockOwner::ThisProcess,
                ..AuditStatus::default()
            }
        } else {
            AuditStatus::default()
        };
        AppState {
            config_manager,
            client_manager,
            dispatcher_service,
            db: RwLock::new(db),
            audit_writer,
            audit_status: RwLock::new(audit_status),
            rotation_started: StdMutex::new(None),
            db_rotation_lock: Mutex::new(()),
            db_maintenance: maintenance::spawn_worker(),
            models_cache: ModelsCache::new(),
            archive_registry,
            active_yyyymm: AtomicI32::new(current),
            next_month_boundary_ms: AtomicI64::new(crate::db::rotation::next_month_boundary_ms(
                current,
            )),
        }
    }

    /// Clone the active store for read-only use. Safe across rotation: the
    /// returned `Arc` keeps the old inode alive until the query finishes.
    ///
    /// `None` means no audit database is attached (standby mode): callers that
    /// need data must degrade explicitly instead of querying an empty database.
    pub async fn active_db(&self) -> Option<Arc<AuditStore>> {
        self.db.read().await.clone()
    }

    /// Whether an audit database is currently attached to this process.
    pub async fn audit_attached(&self) -> bool {
        self.db.read().await.is_some()
    }

    /// 发布「审计库不可用」：启动抢锁失败、standby 重试失败都走这里。
    ///
    /// `since` 只在**刚进入**不可用状态时记录；换原因（锁冲突 → 库损坏）不重置，
    /// 这样 `/health` 的 `for_seconds` 始终表示「这台节点已经多久没在写审计」。
    pub async fn note_audit_unavailable(
        &self,
        lock: LockOwner,
        reason: AuditReason,
        attempts: u64,
        error: Option<String>,
    ) {
        let mut status = self.audit_status.write().await;
        if status.reason.is_none() {
            status.since = Some(std::time::Instant::now());
        }
        status.lock = lock;
        status.reason = Some(reason);
        status.attempts = attempts;
        status.last_error = error;
    }

    /// 发布「审计库已挂载」（standby 接管成功）。
    pub async fn note_audit_attached(&self) {
        let mut status = self.audit_status.write().await;
        let retry_seconds = status.retry_seconds;
        *status = AuditStatus {
            lock: LockOwner::ThisProcess,
            retry_seconds,
            ..AuditStatus::default()
        };
    }

    /// 审计库状态快照（`/health` 用）。`attached` / `broken` 由调用方推导。
    pub async fn audit_status_snapshot(&self) -> AuditStatus {
        self.audit_status.read().await.clone()
    }

    /// 标记「正在轮转」，返回的 guard 在 `Drop` 时清除。
    ///
    /// RAII 是必须的：`rotate_locked` 有多条提前返回（seal 失败、rename 失败），
    /// 手工清除迟早漏一条，`/health` 就会永远停在 `rotating`。
    pub fn begin_rotation(&self) -> RotationGuard<'_> {
        RotationGuard::new(&self.rotation_started)
    }

    /// 轮转已进行多久；`None` 表示当前没有轮转。
    pub fn rotation_elapsed(&self) -> Option<Duration> {
        let started = *self
            .rotation_started
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        started.map(|instant| instant.elapsed())
    }
}

/// [`AppState::begin_rotation`] 的 RAII 标记。
pub struct RotationGuard<'a> {
    slot: &'a StdMutex<Option<Instant>>,
}

impl<'a> RotationGuard<'a> {
    fn new(slot: &'a StdMutex<Option<Instant>>) -> Self {
        *slot.lock().unwrap_or_else(|error| error.into_inner()) = Some(Instant::now());
        Self { slot }
    }
}

impl Drop for RotationGuard<'_> {
    fn drop(&mut self) {
        *self.slot.lock().unwrap_or_else(|error| error.into_inner()) = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotation_guard_marks_and_clears_the_window() {
        let slot = StdMutex::new(None);
        {
            let _guard = RotationGuard::new(&slot);
            assert!(slot.lock().unwrap().is_some(), "轮转窗口必须可见");
        }
        assert!(
            slot.lock().unwrap().is_none(),
            "guard 离开作用域必须清掉标记"
        );
    }
}
