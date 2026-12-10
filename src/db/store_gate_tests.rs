//! 闸门与 `AuditStore` 的联动：饱和时快速失败、guard 归还许可、正常路径不受影响。

use super::AuditStore;
use crate::db::engine::DbError;
use crate::db::gate::Gate;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn temp_path(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    std::env::temp_dir().join(format!(
        "qq-store-gate-{tag}-{}-{nanos}.db",
        std::process::id()
    ))
}

async fn open(
    tag: &str,
    limit: usize,
    timeout: Duration,
) -> (std::path::PathBuf, Arc<AuditStore>, Arc<Gate>) {
    let path = temp_path(tag);
    let gate = Arc::new(Gate::new(limit, timeout));
    let store = AuditStore::open_with_gate(&path, false, Duration::from_secs(5), gate.clone())
        .await
        .unwrap();
    (path, store, gate)
}

#[tokio::test]
async fn saturated_gate_fails_fast_and_recovers_after_guard_drop() {
    let (path, store, gate) = open("saturate", 2, Duration::from_millis(40)).await;

    // 用光全部名额（闸门下界是 2），此后任何读数都必须立刻失败。
    let first = gate.acquire().await.unwrap();
    let second = gate.acquire().await.unwrap();
    assert_eq!(gate.snapshot().inflight, 2);

    match store.read().await {
        Err(DbError::GateTimeout { .. }) => {}
        Err(other) => panic!("expected GateTimeout, got: {other}"),
        Ok(_) => panic!("expected GateTimeout, got a reader guard"),
    }
    assert_eq!(gate.snapshot().rejected, 1);

    drop(first);
    drop(second);
    assert_eq!(gate.snapshot().inflight, 0);

    let reader = store.read().await.expect("permit must come back on drop");
    assert_eq!(gate.snapshot().inflight, 1);
    drop(reader);
    assert_eq!(gate.snapshot().inflight, 0);

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn ordinary_reads_and_writes_return_their_permits() {
    let (path, store, gate) = open("normal", 4, Duration::from_secs(1)).await;

    store
        .execute("INSERT INTO records (id) VALUES (1)", Vec::new())
        .await
        .unwrap();
    let rows = store
        .query("SELECT COUNT(*) FROM records", Vec::new())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);

    let snapshot = gate.snapshot();
    assert_eq!(snapshot.inflight, 0, "permits leaked: {snapshot:?}");
    assert_eq!(snapshot.waiting, 0);
    assert!(
        snapshot.entered >= 2,
        "operations were not admitted: {snapshot:?}"
    );
    assert_eq!(snapshot.rejected, 0);

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn convenience_query_reports_gate_timeout_instead_of_hanging() {
    let (path, store, gate) = open("convenience", 2, Duration::from_millis(30)).await;

    let first = gate.acquire().await.unwrap();
    let second = gate.acquire().await.unwrap();
    let started = std::time::Instant::now();
    match store.query("SELECT 1", Vec::new()).await {
        Err(DbError::GateTimeout { .. }) => {}
        Err(other) => panic!("expected GateTimeout, got: {other}"),
        Ok(_) => panic!("expected GateTimeout, got rows"),
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "gate timeout must fail fast, took {:?}",
        started.elapsed()
    );

    drop(first);
    drop(second);
    assert!(store.query("SELECT 1", Vec::new()).await.is_ok());

    let _ = std::fs::remove_file(&path);
}
