use super::*;
use crate::db::store::AuditStore;
use std::sync::Arc;
use std::time::Duration;

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("qq-aggregate-{tag}-{nanos}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn today_minus(days: i64) -> i64 {
    local_day_ms(now_ms() - days * 86_400_000).unwrap()
}

#[allow(clippy::too_many_arguments)]
async fn insert(
    store: &AuditStore,
    time_ms: i64,
    model: &str,
    status: Value,
    prompt: i64,
    latency: Value,
    ttft: Value,
) {
    store
        .execute(
            "INSERT INTO records (Time, TimeMs, Model, ApiKey, IP, Type, Backend, ClientName, \
             Status, PromptTokens, CompletionTokens, TotalTokens, LatencyMs, TtftMs, SearchText) \
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            vec![
                Value::Text("2026-10-01 00:00:00.000000".to_string()),
                Value::Integer(time_ms),
                Value::Text(model.to_string()),
                Value::Text("sk-a".to_string()),
                Value::Text("10.0.0.1".to_string()),
                Value::Text("chat.completions".to_string()),
                Value::Text("b1".to_string()),
                Value::Text("cli-a".to_string()),
                status,
                Value::Integer(prompt),
                Value::Integer(prompt * 2),
                Value::Integer(prompt * 3),
                latency,
                ttft,
                Value::Text("text".to_string()),
            ],
        )
        .await
        .unwrap();
}

async fn open_store(dir: &Path, name: &str) -> Arc<AuditStore> {
    AuditStore::open(&dir.join(name), false, Duration::from_secs(5))
        .await
        .unwrap()
}

#[tokio::test]
async fn active_rollup_accumulates_only_new_rows() {
    let dir = temp_dir("incremental");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let day1 = today_minus(3);
    let day2 = next_local_day(day1).unwrap();

    insert(
        &store,
        day1 + 1000,
        "gpt-4",
        Value::Integer(200),
        10,
        Value::Real(100.0),
        Value::Null,
    )
    .await;
    insert(
        &store,
        day1 + 2000,
        "gpt-4",
        Value::Integer(500),
        20,
        Value::Real(300.0),
        Value::Null,
    )
    .await;
    insert(
        &store,
        day1 + 3000,
        "",
        Value::Null,
        30,
        Value::Null,
        Value::Null,
    )
    .await;

    ensure_active(&audit_path, "active", &store).await.unwrap();
    assert!(
        active_caught_up(
            &audit_path,
            "active",
            &store,
            next_local_day(day2).unwrap() - 1
        )
        .await
    );

    let slice = read_active_slice(&audit_path, "active", day1, day2)
        .await
        .unwrap();
    assert_eq!(slice.days.len(), 1);
    let acc = slice.days[0].acc;
    assert_eq!(acc.rows_all, 3);
    assert_eq!(acc.counted, 2);
    assert_eq!(acc.success, 1);
    assert_eq!(acc.errors, 1);
    assert_eq!(acc.prompt_tokens, 60);
    assert_eq!(acc.total_tokens, 180);
    assert_eq!(acc.latency_sum, 400.0);
    assert_eq!(acc.latency_count, 2);
    assert_eq!(acc.latency_max, 300.0);
    assert_eq!(slice.dims["model"]["gpt-4"].rows_all, 2);
    assert_eq!(slice.dims["model"]["Unknown"].rows_all, 1);
    let mut distinct = slice.distinct["model"].clone();
    distinct.sort();
    assert_eq!(distinct, vec!["".to_string(), "gpt-4".to_string()]);

    insert(
        &store,
        day1 + 4000,
        "claude",
        Value::Integer(201),
        5,
        Value::Real(50.0),
        Value::Real(7.0),
    )
    .await;
    insert(
        &store,
        day2 + 1000,
        "claude",
        Value::Integer(404),
        1,
        Value::Real(10.0),
        Value::Null,
    )
    .await;

    ensure_active(&audit_path, "active", &store).await.unwrap();
    let slice = read_active_slice(&audit_path, "active", day1, next_local_day(day2).unwrap())
        .await
        .unwrap();
    assert_eq!(slice.days.len(), 2);
    let day1_acc = slice
        .days
        .iter()
        .find(|day| day.day_ms == day1)
        .unwrap()
        .acc;
    assert_eq!(day1_acc.rows_all, 4);
    assert_eq!(day1_acc.counted, 3);
    assert_eq!(day1_acc.success, 2);
    assert_eq!(day1_acc.errors, 1);
    assert_eq!(day1_acc.prompt_tokens, 65);
    assert_eq!(day1_acc.latency_sum, 450.0);
    assert_eq!(day1_acc.ttft_count, 1);
    let day2_acc = slice
        .days
        .iter()
        .find(|day| day.day_ms == day2)
        .unwrap()
        .acc;
    assert_eq!(day2_acc.rows_all, 1);
    assert_eq!(day2_acc.errors, 1);
    let mut models = slice.dims["model"].keys().cloned().collect::<Vec<_>>();
    models.sort();
    assert_eq!(
        models,
        vec![
            "Unknown".to_string(),
            "claude".to_string(),
            "gpt-4".to_string()
        ]
    );
    assert_eq!(slice.latency_hist.values().sum::<i64>(), 4);
}

#[tokio::test]
async fn active_rollup_resets_when_database_rotates() {
    let dir = temp_dir("rotate");
    let audit_path = dir.join("record.db");
    let day = today_minus(2);
    let old_store = open_store(&dir, "record.db").await;
    insert(
        &old_store,
        day + 1000,
        "old",
        Value::Integer(200),
        10,
        Value::Null,
        Value::Null,
    )
    .await;
    ensure_active(&audit_path, "active", &old_store)
        .await
        .unwrap();
    drop(old_store);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", audit_path.display()));
    }

    let new_store = open_store(&dir, "record.db").await;
    insert(
        &new_store,
        day + 5000,
        "new",
        Value::Integer(200),
        1,
        Value::Null,
        Value::Null,
    )
    .await;
    ensure_active(&audit_path, "active", &new_store)
        .await
        .unwrap();

    let slice = read_active_slice(&audit_path, "active", day, next_local_day(day).unwrap())
        .await
        .unwrap();
    let acc = slice.days[0].acc;
    assert_eq!(acc.rows_all, 1);
    assert_eq!(acc.prompt_tokens, 1);
    assert_eq!(
        slice.dims["model"].keys().cloned().collect::<Vec<_>>(),
        vec!["new".to_string()]
    );
}

#[tokio::test]
async fn active_rollup_resets_when_cursor_row_time_changes() {
    let dir = temp_dir("cursor-mismatch");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let day = today_minus(2);
    insert(
        &store,
        day + 1000,
        "old",
        Value::Integer(200),
        10,
        Value::Null,
        Value::Null,
    )
    .await;
    ensure_active(&audit_path, "active", &store).await.unwrap();

    store
        .execute("DELETE FROM records", Vec::new())
        .await
        .unwrap();
    insert(
        &store,
        day + 5000,
        "new",
        Value::Integer(200),
        1,
        Value::Null,
        Value::Null,
    )
    .await;
    ensure_active(&audit_path, "active", &store).await.unwrap();

    let slice = read_active_slice(&audit_path, "active", day, next_local_day(day).unwrap())
        .await
        .unwrap();
    assert_eq!(slice.days[0].acc.rows_all, 1);
    assert_eq!(slice.days[0].acc.prompt_tokens, 1);
    assert_eq!(
        slice.dims["model"].keys().cloned().collect::<Vec<_>>(),
        vec!["new".to_string()]
    );
}

#[tokio::test]
async fn active_rollup_is_not_ready_before_build() {
    let dir = temp_dir("not-ready");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let day = today_minus(1);
    insert(
        &store,
        day + 1000,
        "m",
        Value::Integer(200),
        1,
        Value::Null,
        Value::Null,
    )
    .await;
    assert!(
        !active_caught_up(
            &audit_path,
            "active",
            &store,
            next_local_day(day).unwrap() - 1
        )
        .await
    );
    assert!(
        read_active_slice(&audit_path, "active", day, next_local_day(day).unwrap())
            .await
            .is_none()
    );
}

#[tokio::test]
async fn active_rollup_is_ready_before_today_is_processed() {
    let dir = temp_dir("ready-boundary");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let yesterday = today_minus(1);
    insert(
        &store,
        yesterday + 1000,
        "m",
        Value::Integer(200),
        1,
        Value::Null,
        Value::Null,
    )
    .await;
    ensure_active(&audit_path, "active", &store).await.unwrap();
    insert(
        &store,
        today_minus(0) + 1000,
        "m",
        Value::Integer(200),
        1,
        Value::Null,
        Value::Null,
    )
    .await;
    assert!(
        active_caught_up(
            &audit_path,
            "active",
            &store,
            next_local_day(yesterday).unwrap() - 1
        )
        .await
    );
    assert!(
        !active_caught_up(
            &audit_path,
            "active",
            &store,
            next_local_day(today_minus(0)).unwrap() - 1
        )
        .await
    );
}

#[allow(clippy::too_many_arguments)]
async fn insert_dims(
    store: &AuditStore,
    time_ms: i64,
    model: &str,
    r#type: &str,
    backend: &str,
    client: &str,
) {
    store
        .execute(
            "INSERT INTO records (Time, TimeMs, Model, ApiKey, IP, Type, Backend, ClientName, \
             Status, PromptTokens, CompletionTokens, TotalTokens, LatencyMs, TtftMs, SearchText) \
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            vec![
                Value::Text("2026-10-01 00:00:00.000000".to_string()),
                Value::Integer(time_ms),
                Value::Text(model.to_string()),
                Value::Text("sk-a".to_string()),
                Value::Text("10.0.0.1".to_string()),
                Value::Text(r#type.to_string()),
                Value::Text(backend.to_string()),
                Value::Text(client.to_string()),
                Value::Integer(200),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(3),
                Value::Null,
                Value::Null,
                Value::Text("text".to_string()),
            ],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn active_facets_match_scan_values() {
    let dir = temp_dir("facets");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let day = today_minus(2);
    insert_dims(
        &store,
        day + 1000,
        "gpt-4",
        "chat.completions",
        "b1",
        "cli-a",
    )
    .await;
    insert_dims(&store, day + 2000, "", "", "", "").await;
    insert_dims(&store, day + 3000, "claude", "embeddings", "b2", "cli-b").await;
    ensure_active(&audit_path, "active", &store).await.unwrap();

    let facets = active_facets(&audit_path, "active", &store).await.unwrap();
    assert_eq!(
        facets.models,
        vec!["claude".to_string(), "gpt-4".to_string()]
    );
    assert_eq!(
        facets.types,
        vec!["chat.completions".to_string(), "embeddings".to_string()]
    );
    assert_eq!(facets.backends, vec!["b1".to_string(), "b2".to_string()]);
    assert_eq!(
        facets.clients,
        vec!["cli-a".to_string(), "cli-b".to_string()]
    );

    let (models, types, backends, clients) = crate::db::records_query::query_facets(&store).await;
    assert_eq!(facets.models, models);
    assert_eq!(facets.types, types);
    assert_eq!(facets.backends, backends);
    assert_eq!(facets.clients, clients);
}

#[tokio::test]
async fn active_rollup_resumes_from_checkpoint_after_budget_pause() {
    let dir = temp_dir("resume-active");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let day1 = today_minus(3);
    for index in 0..120_i64 {
        insert(
            &store,
            day1 + 1_000 + index,
            "gpt-4",
            Value::Integer(200),
            10,
            Value::Real(100.0),
            Value::Null,
        )
        .await;
    }

    // 首轮：预算为 0 → 扫完第一块就停，进度必须已落盘。
    let limits = MaintenanceLimits {
        block_rows: 50,
        time_budget: Duration::ZERO,
    };
    ensure_active_with_limits(&audit_path, "active", &store, limits)
        .await
        .unwrap();

    let db = super::open_store(&audit_path).await.unwrap();
    let state = active_state(&db, "active").await.unwrap().unwrap();
    assert_eq!(state.last_id, 50, "第一块的水位应已提交");
    let partial = read_active_slice(&audit_path, "active", day1, next_local_day(day1).unwrap())
        .await
        .unwrap();
    assert_eq!(
        partial.days[0].acc.rows_all, 50,
        "首轮只应累计已提交的块，而不是全表"
    );

    // 第二轮：默认限额，从断点续跑到完成。
    ensure_active(&audit_path, "active", &store).await.unwrap();
    let resumed = read_active_slice(&audit_path, "active", day1, next_local_day(day1).unwrap())
        .await
        .unwrap();
    assert_eq!(resumed.days[0].acc.rows_all, 120);

    // 参照组：同样数据一次性跑完，结果必须逐值相等。
    let ref_dir = temp_dir("resume-active-ref");
    let ref_audit = ref_dir.join("record.db");
    let ref_store = open_store(&ref_dir, "record.db").await;
    for index in 0..120_i64 {
        insert(
            &ref_store,
            day1 + 1_000 + index,
            "gpt-4",
            Value::Integer(200),
            10,
            Value::Real(100.0),
            Value::Null,
        )
        .await;
    }
    ensure_active(&ref_audit, "active", &ref_store)
        .await
        .unwrap();
    let reference = read_active_slice(&ref_audit, "active", day1, next_local_day(day1).unwrap())
        .await
        .unwrap();
    assert_eq!(resumed.days[0].acc.rows_all, reference.days[0].acc.rows_all);
    assert_eq!(
        resumed.days[0].acc.prompt_tokens,
        reference.days[0].acc.prompt_tokens
    );
    assert_eq!(
        resumed.days[0].acc.latency_sum,
        reference.days[0].acc.latency_sum
    );
    assert_eq!(resumed.dims.len(), reference.dims.len());
    assert_eq!(resumed.distinct, reference.distinct);
}

#[tokio::test]
async fn archive_build_resumes_and_matches_single_pass() {
    let dir = temp_dir("resume-build");
    let audit_path = dir.join("record.db");
    let archive_store = open_store(&dir, "archived.db").await;
    // 归档文件单独放一个空文件：它的指纹只用于判定"源文件是否变过"，
    // 不能与归档库本体同名（否则会覆盖数据库文件）。
    let archive_path = dir.join("archived-month.db");
    let day1 = today_minus(10);
    for index in 0..60_i64 {
        insert(
            &archive_store,
            day1 + 1_000 + index,
            "gpt-4",
            Value::Integer(200),
            10,
            Value::Real(100.0),
            Value::Null,
        )
        .await;
    }
    // 归档文件指纹只用于判定"源文件是否变过"，空文件即可。
    std::fs::write(&archive_path, b"").unwrap();

    let db = super::open_store(&audit_path).await.unwrap();
    let input = BuildInput {
        audit_path: &audit_path,
        shard_id: "2026-10",
        archive_path: &archive_path,
        store: &archive_store,
        min_ms: None,
        max_ms: None,
    };

    // 首轮：扫 20 行即暂停，`shard_meta` 不能写入（否则部分结果会被当成完整汇总）。
    let paused = build_with_limits(
        &db,
        &input,
        MaintenanceLimits {
            block_rows: 20,
            time_budget: Duration::ZERO,
        },
    )
    .await
    .unwrap();
    assert!(matches!(paused, BuildOutcome::Paused { rows: 20 }));
    assert!(
        !valid(&db, "2026-10", &archive_path, None, None).await,
        "部分构建不能被当作有效汇总"
    );
    let progress = build_progress(&db, "2026-10").await.unwrap().unwrap();
    assert_eq!(progress.0, 20, "构建游标应已落盘");

    // 续跑：从 20 之后继续到完成。
    let done = build_with_limits(&db, &input, MaintenanceLimits::default())
        .await
        .unwrap();
    assert!(matches!(done, BuildOutcome::Complete { rows: 60, .. }));
    assert!(valid(&db, "2026-10", &archive_path, None, None).await);
    assert_ne!(
        build_progress(&db, "2026-10").await.unwrap().is_some(),
        true,
        "完成后进度行应被清除"
    );

    // 参照组：一次性构建，聚合值必须相等。
    let ref_dir = temp_dir("resume-build-ref");
    let ref_audit = ref_dir.join("record.db");
    let ref_archive_store = open_store(&ref_dir, "archived.db").await;
    let ref_archive = ref_dir.join("archived-month.db");
    for index in 0..60_i64 {
        insert(
            &ref_archive_store,
            day1 + 1_000 + index,
            "gpt-4",
            Value::Integer(200),
            10,
            Value::Real(100.0),
            Value::Null,
        )
        .await;
    }
    std::fs::write(&ref_archive, b"").unwrap();
    let ref_db = super::open_store(&ref_audit).await.unwrap();
    let ref_input = BuildInput {
        audit_path: &ref_audit,
        shard_id: "2026-10",
        archive_path: &ref_archive,
        store: &ref_archive_store,
        min_ms: None,
        max_ms: None,
    };
    build_with_limits(&ref_db, &ref_input, MaintenanceLimits::default())
        .await
        .unwrap();

    for db_handle in [&db, &ref_db] {
        let conn = db_handle.connect().unwrap();
        let rows = conn
            .query(
                "SELECT rows_all, prompt_tokens FROM day_agg WHERE shard_id = ? AND day_ms = ?",
                vec![Value::Text("2026-10".to_string()), Value::Integer(day1)],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_i64(0).unwrap(), 60);
        assert_eq!(rows[0].get_i64(1).unwrap(), 600);
    }
}

#[test]
fn maintenance_limits_fall_back_on_invalid_config() {
    let defaults = MaintenanceLimits::default();
    let fallback = MaintenanceLimits::new(Some(10), Some(0));
    assert_eq!(fallback.block_rows, defaults.block_rows);
    assert_eq!(fallback.time_budget, defaults.time_budget);

    let custom = MaintenanceLimits::new(Some(5_000), Some(60));
    assert_eq!(custom.block_rows, 5_000);
    assert_eq!(custom.time_budget, Duration::from_secs(60));
}

#[tokio::test]
async fn incremental_rounds_do_not_duplicate_dimension_rows() {
    let dir = temp_dir("dedup-dims");
    let audit_path = dir.join("record.db");
    let store = open_store(&dir, "record.db").await;
    let day1 = today_minus(2);

    // 三轮增量：每轮同一批维度值，最终每个 (dim, value) 只能有一行。
    for _round in 0..3 {
        for index in 0..5_i64 {
            insert(
                &store,
                day1 + 1_000 + index,
                "gpt-4",
                Value::Integer(200),
                10,
                Value::Real(100.0),
                Value::Null,
            )
            .await;
        }
        ensure_active(&audit_path, "active", &store).await.unwrap();
    }

    let db = super::open_store(&audit_path).await.unwrap();
    let conn = db.connect().unwrap();
    let rows = conn
        .query(
            "SELECT COUNT(*), COUNT(DISTINCT dim || '/' || value) FROM day_dim \
             WHERE shard_id = ? AND day_ms = ?",
            vec![Value::Text("active".to_string()), Value::Integer(day1)],
        )
        .await
        .unwrap();
    let total = rows[0].get_i64(0).unwrap();
    let unique = rows[0].get_i64(1).unwrap();
    assert_eq!(total, unique, "重复轮次不得产生重复的维度行");
    assert!(unique > 0);

    let distinct = conn
        .query(
            "SELECT COUNT(*), COUNT(DISTINCT dim || '/' || value) FROM day_distinct \
             WHERE shard_id = ? AND day_ms = ?",
            vec![Value::Text("active".to_string()), Value::Integer(day1)],
        )
        .await
        .unwrap();
    assert_eq!(
        distinct[0].get_i64(0).unwrap(),
        distinct[0].get_i64(1).unwrap(),
        "去重集合不得出现重复键"
    );

    // 三轮 × 5 行 = 15 行总量，确认按 key 合并没有丢数据。
    let agg = conn
        .query(
            "SELECT rows_all FROM day_agg WHERE shard_id = ? AND day_ms = ?",
            vec![Value::Text("active".to_string()), Value::Integer(day1)],
        )
        .await
        .unwrap();
    assert_eq!(agg[0].get_i64(0).unwrap(), 15);
}

/// 并发首次打开 rollup 库只能初始化一次：否则面板突发会各开一份、各钉一个 worker。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_rollup_open_initialises_once() {
    let dir = temp_dir("rollup-open-once");
    let active = dir.join("record.db");
    let cache = Arc::new(RollupCache::new());

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let cache = cache.clone();
        let active = active.clone();
        tasks.push(tokio::spawn(async move { cache.open(&active).await }));
    }

    let mut dbs = Vec::new();
    for task in tasks {
        dbs.push(task.await.unwrap().unwrap());
    }
    assert!(
        dbs[1..].iter().all(|db| Arc::ptr_eq(&dbs[0], db)),
        "concurrent opens returned different handles"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
