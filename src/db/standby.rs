//! Standby（备用实例）的审计库接管循环。
//!
//! 多副本部署下，三台机器共享同一个审计库文件，而 turso 的本地引擎在 `open`
//! 时对库文件加跨进程排他锁：同一时刻只有一台进程能写。抢不到锁的节点以
//! standby 模式启动——HTTP 服务照常对外（路由 LLM 请求不依赖审计库），审计
//! 记录丢弃并计数——本模块在后台持续重试打开审计库，一旦成功就把它挂到
//! [`AppState`] 与写队列上，完成接管。
//!
//! 这把文件锁本身就是天然的选主：不需要进程之间互相通信，也不需要把 VIP
//! 状态告诉网关；旧的 active 退出（优雅停或崩溃）→ 锁被内核释放 → 任意一台
//! standby 的下一次重试成功即完成切换。

use std::sync::Arc;
use std::time::Duration;

use tracing::{debug, error, info, warn};

use crate::db::store::AuditStore;
use crate::state::app_state::AppState;

/// 默认重试间隔（秒）。
pub const DEFAULT_RETRY_SEC: u64 = 5;

/// 每隔多少次失败重试打一条 `info`（其余降为 `debug`，避免 NFS 上刷日志）。
const LOG_EVERY: u64 = 12;

/// 连续多少次「库文件不存在」才允许 `init_db` 创建新库。
///
/// 月度轮转的顺序是 seal → rename → 新建，中间有毫秒级的空窗；standby 若正好
/// 在这个窗口里 `init_db`，会替 active 建一个新库并把锁抢走，导致 active 轮转
/// 失败后彻底不落审计。等几个重试周期再创建就完全避开了这个窗口。
const MISSING_FILE_TOLERANCE: u64 = 3;

/// 读取 `AUDIT_DB_RETRY_SEC`（下限 1 秒，上限 300 秒）。
pub fn retry_interval() -> Duration {
    let seconds = std::env::var("AUDIT_DB_RETRY_SEC")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_RETRY_SEC)
        .clamp(1, 300);
    Duration::from_secs(seconds)
}

/// 本进程与审计库**文件锁**的关系。
///
/// turso 的文件锁只会在 `open` 失败时回一句 `"File is locked by another
/// process"`，拿不到持有者的 PID / 主机名，因此这里只能表达「有没有冲突」，
/// 不能表达「锁在谁手里」。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockOwner {
    /// 本进程持有库文件锁（active）。
    ThisProcess,
    /// 另一个进程持有：`init_db` 返回 lock contention（见 `DbError::is_lock_contention`）。
    AnotherProcess,
    /// 判断不了：库文件缺失、schema 过新、损坏、权限……
    Unknown,
}

impl LockOwner {
    /// Stable label for `/health` and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ThisProcess => "this_process",
            Self::AnotherProcess => "another_process",
            Self::Unknown => "unknown",
        }
    }
}

/// 当前不处于 `attached` 的原因。
///
/// 区分它是有意义的：`lock_held` / `file_missing` 会自愈，`init_failed` /
/// `rotation_failed` 必须人动手——以前 `/health` 只有一个 `standby`，两种
/// 情况长得一模一样。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditReason {
    /// 另一个进程持锁，等它退出就会自愈。
    LockHeld,
    /// 库文件暂时不存在（轮转窗口 / 挂载未就绪），等几轮再建。
    FileMissing,
    /// 打开失败且不是锁冲突（schema 过新 / 损坏 / 权限）。
    InitFailed,
    /// 曾经挂载成功，轮转 `seal` 之后没能 `resume` 回来。
    RotationFailed,
}

impl AuditReason {
    /// Stable label for `/health` and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LockHeld => "lock_held",
            Self::FileMissing => "file_missing",
            Self::InitFailed => "init_failed",
            Self::RotationFailed => "rotation_failed",
        }
    }
}

/// 供 `/health` 读取的审计库状态快照。
///
/// 只记录「为什么不在写」，`attached` / `broken` 由读取方结合
/// `AppState::audit_attached()` 与 `AuditWriter::holds_store()` 推导，
/// 因此不会出现「状态字段忘了更新」的漂移。
#[derive(Debug, Clone)]
pub struct AuditStatus {
    pub lock: LockOwner,
    pub reason: Option<AuditReason>,
    /// 自上次可用以来（或自启动以来）的重试次数。
    pub attempts: u64,
    /// 后台重试间隔（`AUDIT_DB_RETRY_SEC`）。
    pub retry_seconds: u64,
    /// 进入「不可用」的时刻；`attached` 时为 `None`。
    pub since: Option<std::time::Instant>,
    /// 最后一次失败原因（原样来自 turso，可能带库文件路径）。
    pub last_error: Option<String>,
}

impl Default for AuditStatus {
    fn default() -> Self {
        Self {
            lock: LockOwner::Unknown,
            reason: None,
            attempts: 0,
            retry_seconds: retry_interval().as_secs(),
            since: None,
            last_error: None,
        }
    }
}

/// 后台等待并接管审计库；返回的句柄可用于观察（测试/诊断）。
pub fn spawn_attach(app_state: Arc<AppState>) -> tokio::task::JoinHandle<()> {
    let interval = retry_interval();
    tokio::spawn(async move {
        let mut attempts: u64 = 0;
        let mut missing_rounds: u64 = 0;
        loop {
            tokio::time::sleep(interval).await;
            attempts += 1;

            // 库文件不存在：先忍住别建，避免和 active 的月度轮转抢窗口。
            let probe = crate::db::resolve_db_path();
            let exists = tokio::task::spawn_blocking(move || probe.exists())
                .await
                .unwrap_or(true);
            if !exists {
                missing_rounds += 1;
                // 文件缺失也是「不在写审计」，必须让 `/health` 看见而不是只在
                // debug 日志里；挂载没就绪时这是最快能看到的信号。
                app_state
                    .note_audit_unavailable(
                        LockOwner::Unknown,
                        AuditReason::FileMissing,
                        attempts,
                        None,
                    )
                    .await;
                if missing_rounds < MISSING_FILE_TOLERANCE {
                    debug!(
                        missing_rounds,
                        "audit database file is absent; waiting before creating it"
                    );
                    continue;
                }
            } else {
                missing_rounds = 0;
            }

            // 打开库是最贵的 IO（NFS 上建库/建连可能几十秒）：与查询共用同一个
            // 全局名额。拿不到名额只是「稍后再来」，不改变 standby 的健康语义。
            let opened = async {
                let _permit = crate::db::gate::acquire().await?;
                crate::db::init_db().await
            }
            .await;

            match opened {
                Ok(store) => match attach(&app_state, store).await {
                    Ok(()) => {
                        info!(
                            attempts,
                            "audit database acquired; promoted from standby to active"
                        );
                        return;
                    }
                    Err(error) => {
                        error!(
                            %error,
                            "audit database opened but could not be attached; retrying"
                        );
                        app_state
                            .note_audit_unavailable(
                                LockOwner::Unknown,
                                AuditReason::InitFailed,
                                attempts,
                                Some(error.to_string()),
                            )
                            .await;
                    }
                },
                Err(error) if error.is_transient() => {
                    debug!(
                        attempts,
                        %error,
                        "audit database open deferred (transient); retrying later"
                    );
                }
                Err(error) => {
                    let lock_contention = error.is_lock_contention();
                    app_state
                        .note_audit_unavailable(
                            if lock_contention {
                                LockOwner::AnotherProcess
                            } else {
                                LockOwner::Unknown
                            },
                            if lock_contention {
                                AuditReason::LockHeld
                            } else {
                                AuditReason::InitFailed
                            },
                            attempts,
                            Some(error.to_string()),
                        )
                        .await;
                    if lock_contention {
                        // 只在进入 standby 时打一条 info；之后每次重试降到 debug。
                        // 否则按 LOG_EVERY 周期写 system 日志，standby 一天要白写几千行。
                        if attempts == 1 {
                            info!(
                                attempts,
                                retry_sec = interval.as_secs(),
                                "audit database is still held by another instance; staying in standby"
                            );
                        } else {
                            debug!(attempts, %error, "audit database still locked");
                        }
                    } else {
                        // 损坏/版本过新/权限问题：锁释放也不会好，但仍继续重试，
                        // 让运维把问题修好后无需重启进程。
                        if attempts % LOG_EVERY == 1 {
                            warn!(
                                attempts,
                                %error,
                                "cannot attach the audit database (not a lock conflict); retrying"
                            );
                        }
                    }
                }
            }
        }
    })
}

/// 把已打开的库挂到状态与写队列上，并让轮转/汇总跟上。
///
/// 顺序很重要：先让写队列持有新库（`resume` 会重新计算 `next_id`），再对外
/// 宣告 attached。这样并发的请求要么看到「未挂载」而丢弃审计，要么看到
/// 「已挂载」且写队列已经就绪，不会出现「库在但写不进去」的窗口。
async fn attach(
    app_state: &Arc<AppState>,
    store: Arc<AuditStore>,
) -> Result<(), crate::db::engine::DbError> {
    app_state.audit_writer.resume(store.clone()).await?;
    *app_state.db.write().await = Some(store.clone());
    // 写队列已持有新库、`AppState` 也已挂载：此刻起 `/health` 应当报 attached。
    app_state.note_audit_attached().await;

    // 接管瞬间补齐轮转状态：上一个 active 可能在月初切换时宕机，
    // 本节点必须知道当前数据月份，否则跨月轮转会被推迟。
    crate::db::rotation::init_rotation_state(app_state).await;

    // 派生汇总预热可能很慢（大库/NFS），放到后台，别挡住 attach 返回。
    tokio::spawn(async move {
        crate::db::warm_active_rollup(&store).await;
    });
    Ok(())
}
