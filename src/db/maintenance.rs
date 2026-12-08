//! 夜间 DB 维护（active rollup、FTS `OPTIMIZE INDEX`）专用执行线程。
//!
//! Turso 的 "async" facade 并不把 IO 卸载到独立线程：语句 future 的
//! pread/pwrite/fsync 是在 poll 它的任务所在线程上同步执行的。审计库落在
//! 网络文件系统（Leofs）上时，一次卡住的文件系统 I/O 会钉死对应的 tokio
//! worker；04:00 的 rollup/OPTIMIZE 这类重活足以钉光整个 worker 池，让
//! 与数据库无关的模型请求也一起 504。
//!
//! 因此把这类**重且可预期**的维护任务从请求所在的 runtime 挪到一条专用的
//! `db-maintenance` OS 线程（自带 current-thread runtime）。文件系统挂死时
//! 被钉死的只有这一条线程：请求转发、健康检查不受影响，维护任务恢复后
//! 按序消化积压。
//!
//! 注意：普通流量的审计写入与面板查询仍跑在主 runtime 上，本模块不改变
//! 它们的行为；这里只隔离维护类任务。

use std::any::Any;
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::thread;

use tokio::sync::mpsc;

/// 一个即发即弃的维护任务。
pub type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

/// 待执行维护任务的队列深度。夜间任务每天最多两三个，小队列足以扛过
/// 一个文件系统缓慢的夜晚，同时保证提交方永不阻塞。
const QUEUE_CAPACITY: usize = 4;

/// 向 `db-maintenance` 线程提交维护任务的句柄。
#[derive(Clone)]
pub struct Worker {
    tx: mpsc::Sender<Job>,
}

impl Worker {
    /// 提交一个维护任务。**永不阻塞**：队列满（维护线程正卡在缓慢 I/O 上）
    /// 或线程不可用时，任务被丢弃并记录告警。
    pub fn submit(&self, job: Job) -> bool {
        match self.tx.try_send(job) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!("db maintenance queue is full; job dropped");
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                tracing::warn!("db maintenance worker is unavailable; job dropped");
                false
            }
        }
    }
}

/// 启动专用维护线程。返回的句柄在线程无法启动时退化为"丢弃并告警"——
/// 网关必须继续服务请求，维护功能缺位好过整个进程起不来。
pub fn spawn_worker() -> Worker {
    let (tx, mut rx) = mpsc::channel::<Job>(QUEUE_CAPACITY);
    let spawned = thread::Builder::new()
        .name("db-maintenance".to_string())
        .spawn(move || {
            // `enable_all`：任务里的锁获取（`acquire_build_lock`）使用
            // `tokio::time::sleep`/`Instant`，需要时间驱动。
            let runtime =
                match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        tracing::error!(%error, "cannot build db maintenance runtime");
                        return;
                    }
                };
            while let Some(job) = rx.blocking_recv() {
                // 单个任务 panic 不允许带走维护线程：捕获后继续服务下一个。
                let outcome = catch_unwind(AssertUnwindSafe(|| runtime.block_on(job)));
                if let Err(payload) = outcome {
                    tracing::error!(panic = %panic_message(&payload), "db maintenance job panicked");
                }
            }
        });
    if let Err(error) = spawned {
        tracing::error!(%error, "cannot spawn db maintenance thread");
    }
    Worker { tx }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio::sync::oneshot;

    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    async fn receive<T>(rx: oneshot::Receiver<T>) -> T {
        tokio::time::timeout(TEST_TIMEOUT, rx)
            .await
            .expect("maintenance job did not complete in time")
            .expect("job sender dropped before sending")
    }

    #[tokio::test]
    async fn jobs_run_on_the_dedicated_maintenance_thread() {
        let worker = spawn_worker();
        let (tx, rx) = oneshot::channel();
        assert!(worker.submit(Box::pin(async move {
            let _ = tx.send(thread::current().name().map(str::to_string));
        })));
        let name = receive(rx).await;
        assert_eq!(name.as_deref(), Some("db-maintenance"));
    }

    #[tokio::test]
    async fn a_blocked_job_does_not_stall_the_caller_runtime() {
        let worker = spawn_worker();

        // 调用方 runtime 上的心跳任务：维护线程被阻塞期间必须照常跳动。
        let ticks = Arc::new(AtomicUsize::new(0));
        let counter = ticks.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(10)).await;
                counter.fetch_add(1, Ordering::Relaxed);
            }
        });

        // 模拟文件系统卡死：在维护线程上做 300ms 阻塞 I/O。
        let (tx, rx) = oneshot::channel();
        let submitted = Instant::now();
        assert!(worker.submit(Box::pin(async move {
            thread::sleep(Duration::from_millis(300));
            let _ = tx.send(submitted.elapsed());
        })));

        // 维护线程应当正卡在任务里；此刻调用方 runtime 仍在跳动。
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mid_ticks = ticks.load(Ordering::Relaxed);
        let elapsed = receive(rx).await;

        assert!(
            elapsed >= Duration::from_millis(250),
            "blocking job did not actually run: {elapsed:?}"
        );
        assert!(
            mid_ticks >= 5,
            "caller runtime was stalled by the blocked job: {mid_ticks} ticks in 150ms"
        );
    }

    #[tokio::test]
    async fn a_panicking_job_does_not_kill_the_worker() {
        let worker = spawn_worker();
        assert!(worker.submit(Box::pin(async move {
            panic!("intentional maintenance panic");
        })));
        // 给 panic 任务一点时间被取走并展开。
        tokio::time::sleep(Duration::from_millis(100)).await;

        let (tx, rx) = oneshot::channel();
        assert!(worker.submit(Box::pin(async move {
            let _ = tx.send(());
        })));
        receive(rx).await; // 线程存活，后续任务照常执行。
    }

    #[tokio::test]
    async fn submit_never_blocks_when_the_queue_is_full() {
        let worker = spawn_worker();

        // 先让维护线程确定性地卡在一个门控任务上。
        let (started_tx, started_rx) = oneshot::channel();
        let (gate_tx, gate_rx) = oneshot::channel::<()>();
        assert!(worker.submit(Box::pin(async move {
            let _ = started_tx.send(());
            let _ = gate_rx.await;
        })));
        receive(started_rx).await;

        // 填满有界队列。
        for _ in 0..QUEUE_CAPACITY {
            assert!(worker.submit(Box::pin(async {})));
        }
        // 再提交必须立即返回 false 而不是阻塞调用方。
        assert!(!worker.submit(Box::pin(async {})));

        let _ = gate_tx.send(());
    }
}
