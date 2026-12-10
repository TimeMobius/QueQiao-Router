//! 全局在飞审计库操作闸门（admission control）。
//!
//! turso 的 "async" facade 并不把 IO 卸载到独立线程：语句 future 的
//! pread/pwrite/fsync 在 poll 它的 tokio worker 上同步执行（见
//! `turso_core::io::unix`）。一次卡死的文件系统 I/O 会钉死一个 worker，而审计库
//! 落在网络文件系统上时这种钉死可能长时间不归还。
//!
//! 这里给「同时在飞的审计库操作」设一个全局上限：拿不到许可的调用在
//! [`Gate::timeout`] 内直接失败（面板 503、审计记录丢弃），而不是无限排队。
//! 这样最坏情况下被钉死的 worker 数是 **有上界** 的，路由/健康检查仍拿得到线程。
//!
//! 许可与调用方的 guard 同生命周期，Drop 即归还，不需要显式释放。

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use once_cell::sync::Lazy;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::db::engine::DbError;

/// 默认同时在飞上限：正常峰值（active 分片 8 reader + analysis 8 + writer 1 +
/// rollup 1）约 18~25，留一倍余量，同时保住 128 个 worker 里的大部分给路由。
pub const DEFAULT_MAX_INFLIGHT: usize = 32;
/// 默认许可等待上限。
pub const DEFAULT_ACQUIRE_TIMEOUT_MS: u64 = 1_000;

/// 下限取 2 而不是 1：迁移/接管路径里存在「持有一个名额、内部写入再取一个」的
/// 嵌套获取，配成 1 会让这些路径永远超时。
const MIN_INFLIGHT_LIMIT: usize = 2;
const MAX_INFLIGHT_LIMIT: usize = 4_096;
const MAX_ACQUIRE_TIMEOUT_MS: u64 = 60_000;
/// 饱和告警的最小间隔，避免每个被拒请求刷一行日志。
const REJECT_LOG_INTERVAL_MS: u64 = 10_000;

static GLOBAL: Lazy<Arc<Gate>> = Lazy::new(|| Arc::new(Gate::from_env()));

/// 进程内共享的闸门。所有 `AuditStore`（含归档分片）都用它。
pub fn global() -> Arc<Gate> {
    Arc::clone(&GLOBAL)
}

/// 便捷入口：从全局闸门取一个名额。
///
/// 用于**不经过 `AuditStore`** 但同样会做慢 IO 的建库/建连路径（归档 lazy
/// open、rollup 库首次打开、standby 接管）。注意不要在已持有名额的代码里再次
/// 调用——嵌套获取会把名额需求放大一倍。
pub async fn acquire() -> Result<OwnedSemaphorePermit, DbError> {
    let gate = global();
    gate.acquire().await
}

/// 闸门的可观测快照（由 `/metrics` 抓取时更新）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GateSnapshot {
    pub limit: usize,
    pub inflight: usize,
    pub waiting: usize,
    pub entered: u64,
    pub rejected: u64,
    pub timeout_ms: u64,
}

/// 有界并发许可池。
pub struct Gate {
    permits: Arc<Semaphore>,
    limit: usize,
    timeout: Duration,
    waiting: AtomicUsize,
    entered: AtomicU64,
    rejected: AtomicU64,
    last_reject_log_ms: AtomicU64,
}

impl Gate {
    pub fn new(limit: usize, timeout: Duration) -> Self {
        let limit = limit.clamp(MIN_INFLIGHT_LIMIT, MAX_INFLIGHT_LIMIT);
        let timeout = timeout
            .max(Duration::from_millis(1))
            .min(Duration::from_millis(MAX_ACQUIRE_TIMEOUT_MS));
        Self {
            permits: Arc::new(Semaphore::new(limit)),
            limit,
            timeout,
            waiting: AtomicUsize::new(0),
            entered: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            last_reject_log_ms: AtomicU64::new(0),
        }
    }

    /// `DB_MAX_INFLIGHT`（默认 32）与 `DB_GATE_TIMEOUT_MS`（默认 1000）。
    pub fn from_env() -> Self {
        Self::new(
            env_usize("DB_MAX_INFLIGHT", DEFAULT_MAX_INFLIGHT),
            Duration::from_millis(env_u64("DB_GATE_TIMEOUT_MS", DEFAULT_ACQUIRE_TIMEOUT_MS)),
        )
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// 取得一个在飞名额；超时返回 [`DbError::GateTimeout`]，不排队等下去。
    pub async fn acquire(&self) -> Result<OwnedSemaphorePermit, DbError> {
        match self.permits.clone().try_acquire_owned() {
            Ok(permit) => {
                self.entered.fetch_add(1, Ordering::Relaxed);
                return Ok(permit);
            }
            Err(TryAcquireError::Closed) => return Err(DbError::Closed),
            Err(TryAcquireError::NoPermits) => {}
        }

        self.waiting.fetch_add(1, Ordering::Relaxed);
        let outcome =
            tokio::time::timeout(self.timeout, self.permits.clone().acquire_owned()).await;
        self.waiting.fetch_sub(1, Ordering::Relaxed);

        match outcome {
            Ok(Ok(permit)) => {
                self.entered.fetch_add(1, Ordering::Relaxed);
                Ok(permit)
            }
            Ok(Err(_closed)) => Err(DbError::Closed),
            Err(_elapsed) => {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                self.log_rejection();
                Err(DbError::GateTimeout {
                    limit: self.limit,
                    timeout: self.timeout,
                })
            }
        }
    }

    pub fn snapshot(&self) -> GateSnapshot {
        GateSnapshot {
            limit: self.limit,
            inflight: self.limit.saturating_sub(self.permits.available_permits()),
            waiting: self.waiting.load(Ordering::Relaxed),
            entered: self.entered.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            timeout_ms: u64::try_from(self.timeout.as_millis()).unwrap_or(u64::MAX),
        }
    }

    fn log_rejection(&self) {
        let now = now_ms();
        let last = self.last_reject_log_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < REJECT_LOG_INTERVAL_MS
            || self
                .last_reject_log_ms
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        let snapshot = self.snapshot();
        tracing::warn!(
            limit = snapshot.limit,
            inflight = snapshot.inflight,
            waiting = snapshot.waiting,
            rejected = snapshot.rejected,
            timeout_ms = snapshot.timeout_ms,
            "audit database gate is saturated; operations are being rejected"
        );
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_millis(40);

    #[tokio::test]
    async fn saturated_gate_rejects_within_timeout() {
        let gate = Gate::new(MIN_INFLIGHT_LIMIT, SHORT);
        let mut held = Vec::new();
        for _ in 0..MIN_INFLIGHT_LIMIT {
            held.push(gate.acquire().await.unwrap());
        }

        let started = std::time::Instant::now();
        let rejected = gate.acquire().await;
        let elapsed = started.elapsed();

        match rejected {
            Err(DbError::GateTimeout { limit, timeout }) => {
                assert_eq!(limit, MIN_INFLIGHT_LIMIT);
                assert_eq!(timeout, SHORT);
            }
            other => panic!("expected GateTimeout, got {other:?}"),
        }
        assert!(elapsed >= SHORT, "rejected too early: {elapsed:?}");
        assert_eq!(gate.snapshot().rejected, 1);

        held.clear();
        let reused = gate.acquire().await.expect("permit must be reusable");
        drop(reused);
        assert_eq!(gate.snapshot().inflight, 0);
    }

    #[tokio::test]
    async fn snapshot_tracks_inflight_and_entered() {
        let gate = Gate::new(4, SHORT);
        assert_eq!(gate.snapshot().inflight, 0);

        let a = gate.acquire().await.unwrap();
        let b = gate.acquire().await.unwrap();
        let snapshot = gate.snapshot();
        assert_eq!(snapshot.limit, 4);
        assert_eq!(snapshot.inflight, 2);
        assert_eq!(snapshot.entered, 2);

        drop(a);
        drop(b);
        let snapshot = gate.snapshot();
        assert_eq!(snapshot.inflight, 0);
        assert_eq!(snapshot.entered, 2);
    }

    #[tokio::test]
    async fn waiting_permits_are_granted_in_order_after_release() {
        let gate = Arc::new(Gate::new(MIN_INFLIGHT_LIMIT, Duration::from_secs(5)));
        let mut held = Vec::new();
        for _ in 0..MIN_INFLIGHT_LIMIT {
            held.push(gate.acquire().await.unwrap());
        }

        let waiter = {
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                let permit = gate.acquire().await.expect("waiter should get a permit");
                drop(permit);
            })
        };

        // 让 waiter 进入等待队列后再观察计数。
        for _ in 0..50 {
            if gate.snapshot().waiting == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(gate.snapshot().waiting, 1);

        drop(held);
        waiter.await.unwrap();
        assert_eq!(gate.snapshot().waiting, 0);
        assert_eq!(gate.snapshot().inflight, 0);
    }

    #[test]
    fn limit_and_timeout_are_clamped_to_a_sane_range() {
        assert_eq!(Gate::new(0, SHORT).limit(), MIN_INFLIGHT_LIMIT);
        assert_eq!(Gate::new(usize::MAX, SHORT).limit(), MAX_INFLIGHT_LIMIT);
        assert_eq!(
            Gate::new(1, Duration::ZERO).timeout(),
            Duration::from_millis(1)
        );
        assert_eq!(
            Gate::new(1, Duration::from_secs(3600)).timeout(),
            Duration::from_millis(MAX_ACQUIRE_TIMEOUT_MS)
        );
    }

    #[test]
    fn env_values_fall_back_on_garbage() {
        assert_eq!(env_usize("QQ_GATE_TEST_UNSET", 7), 7);
        assert_eq!(env_u64("QQ_GATE_TEST_UNSET", 9), 9);
        std::env::set_var("QQ_GATE_TEST_ZERO", "0");
        assert_eq!(env_usize("QQ_GATE_TEST_ZERO", 7), 7);
        assert_eq!(env_u64("QQ_GATE_TEST_ZERO", 9), 9);
        std::env::set_var("QQ_GATE_TEST_TEXT", "abc");
        assert_eq!(env_usize("QQ_GATE_TEST_TEXT", 7), 7);
        std::env::set_var("QQ_GATE_TEST_OK", "12");
        assert_eq!(env_usize("QQ_GATE_TEST_OK", 7), 12);
        for name in ["QQ_GATE_TEST_ZERO", "QQ_GATE_TEST_TEXT", "QQ_GATE_TEST_OK"] {
            std::env::remove_var(name);
        }
    }
}
