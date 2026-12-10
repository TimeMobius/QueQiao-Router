//! Prometheus gauges for the audit-database in-flight gate.
//!
//! 这几个指标回答的是同一个问题：**此刻有多少审计库操作正占着 tokio worker**。
//! 一旦 `db_gate_rejected` 开始增长，说明闸门已经饱和、面板查询在快速失败，
//! 应立刻去看 `db_gate_inflight` 是否长期顶在上限——那通常意味着文件系统卡住。

use once_cell::sync::Lazy;
use prometheus::{register_int_gauge, IntGauge};

use crate::db::gate::GateSnapshot;

static LIMIT: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!(
        "db_gate_limit",
        "Configured in-flight audit-db operation limit"
    )
    .unwrap()
});
static INFLIGHT: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!(
        "db_gate_inflight",
        "Audit-db operations currently in flight"
    )
    .unwrap()
});
static WAITING: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!("db_gate_waiting", "Operations waiting for a gate permit").unwrap()
});
static ENTERED: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!(
        "db_gate_entered",
        "Audit-db operations admitted since start"
    )
    .unwrap()
});
static REJECTED: Lazy<IntGauge> = Lazy::new(|| {
    register_int_gauge!(
        "db_gate_rejected",
        "Audit-db operations rejected after waiting for a permit"
    )
    .unwrap()
});
static TIMEOUT_MS: Lazy<IntGauge> =
    Lazy::new(|| register_int_gauge!("db_gate_timeout_ms", "Gate permit wait timeout").unwrap());

fn set(gauge: &IntGauge, value: u64) {
    gauge.set(i64::try_from(value).unwrap_or(i64::MAX));
}

pub fn update(snapshot: &GateSnapshot) {
    set(&LIMIT, u64::try_from(snapshot.limit).unwrap_or(u64::MAX));
    set(
        &INFLIGHT,
        u64::try_from(snapshot.inflight).unwrap_or(u64::MAX),
    );
    set(
        &WAITING,
        u64::try_from(snapshot.waiting).unwrap_or(u64::MAX),
    );
    set(&ENTERED, snapshot.entered);
    set(&REJECTED, snapshot.rejected);
    set(&TIMEOUT_MS, snapshot.timeout_ms);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_publishes_snapshot() {
        let snapshot = GateSnapshot {
            limit: 32,
            inflight: 5,
            waiting: 2,
            entered: 100,
            rejected: 3,
            timeout_ms: 1_000,
        };
        update(&snapshot);
        assert_eq!(LIMIT.get(), 32);
        assert_eq!(INFLIGHT.get(), 5);
        assert_eq!(WAITING.get(), 2);
        assert_eq!(ENTERED.get(), 100);
        assert_eq!(REJECTED.get(), 3);
        assert_eq!(TIMEOUT_MS.get(), 1_000);
    }
}
