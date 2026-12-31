//! 游标全量遍历的集成测试：跨分片、多值筛选、滚动迁移。
//!
//! 这三类场景是导出接口正确性的基线——导出复用 `query_records_multi`，
//! 所以"翻页不重不漏"必须先在查询层被证明。
//!
//! 通过 `#[path]` 挂在 `db::records_query` 下，可复用其私有类型与模块导入。

use super::*;

fn temp_db_path(tag: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    std::env::temp_dir().join(format!(
        "qq_records_walk_{}_{}_{}.db",
        std::process::id(),
        tag,
        nanos
    ))
}

async fn make_db(path: &std::path::Path) -> Arc<AuditStore> {
    AuditStore::open(path, false, std::time::Duration::from_secs(5))
        .await
        .unwrap()
}

/// 插入一条最小记录；`type_` 为审计表里的 `Type` 字面量。
async fn insert(store: &AuditStore, id: i64, time_ms: i64, type_: &str) {
    store
        .execute(
            "INSERT INTO records (id, Time, TimeMs, Type, Model, Status, Prompt) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            vec![
                Value::Integer(id),
                Value::Text("2026-11-27 00:00:00.000000".to_string()),
                Value::Integer(time_ms),
                Value::Text(type_.to_string()),
                Value::Text("test-model".to_string()),
                Value::Integer(200),
                Value::Text("hello".to_string()),
            ],
        )
        .await
        .unwrap();
}

/// 把一页 item 折成便于比对的 `(timeMs, id, shard)`。
fn key_of(item: &JsonValue) -> (i64, i64, String) {
    (
        item["timeMs"].as_i64().unwrap(),
        item["id"].as_i64().unwrap(),
        item["shard"].as_str().unwrap().to_string(),
    )
}

/// 按 `limit` 逐页翻到底，返回全部 `(timeMs, id, shard)`。
async fn walk_all(
    active: &Arc<AuditStore>,
    archives: &[ShardInput],
    limit: i64,
    base: &ListParams,
) -> Vec<(i64, i64, String)> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let params = ListParams {
            limit: Some(limit),
            cursor: cursor.clone(),
            ..base.clone()
        };
        let (items, next, _, _) = query_records_multi(active, archives, &params)
            .await
            .unwrap();
        out.extend(items.iter().map(key_of));
        match next {
            Some(c) => {
                assert_ne!(Some(c.clone()), cursor, "游标必须前进，否则会死循环");
                cursor = Some(c);
            }
            None => break,
        }
        assert!(out.len() <= 10_000, "翻页未终止");
    }
    out
}

#[tokio::test]
#[ignore = "isolated export pagination benchmark"]
async fn export_cursor_deep_page_benchmark() {
    let path = temp_db_path("cursor_bench");
    let store = make_db(&path).await;
    store.execute("WITH RECURSIVE n(k) AS (VALUES(1) UNION ALL SELECT k+1 FROM n WHERE k < 60000) INSERT INTO records (id, TimeMs, Type, Model) SELECT k, k, 'chat.completions', 'test-model' FROM n", vec![]).await.unwrap();
    let base = ListParams {
        from: Some(100),
        to: Some(60000),
        model: Some("test-model".into()),
        limit: Some(25),
        ..Default::default()
    };
    let (filters, binds) = build_filters(&base);
    let old_sql = format!("SELECT {LIST_COLS} FROM records{filters} AND ((TimeMs, id) < (?, ?) OR ((TimeMs, id) = (?, ?) AND ? = 1)) ORDER BY TimeMs DESC, id DESC LIMIT ?");
    let mut old_items = Vec::new();
    let mut new_items = Vec::new();
    for optimized in [false, true] {
        let start = std::time::Instant::now();
        for time in (2000..2500).step_by(25) {
            if optimized {
                let mut params = base.clone();
                params.cursor = Some(format_cursor(time, time, Some(ACTIVE_SHARD)));
                let (items, _, _, _) =
                    query_records_multi_opts(&store, &[], &params, QueryMode::Export)
                        .await
                        .unwrap();
                new_items.extend(items.iter().map(|item| item["id"].as_i64().unwrap()));
            } else {
                let mut args = binds.clone();
                args.extend([time, time, time, time, 0, 26].map(Value::Integer));
                let rows = store.query(&old_sql, args).await.unwrap();
                old_items.extend(rows.iter().take(25).map(|row| int(row, "id").unwrap()));
            }
        }
        eprintln!("cursor optimized={optimized}: {:?}", start.elapsed());
    }
    assert_eq!(old_items, new_items);
    drop(store);
    let _ = std::fs::remove_file(path);
}

fn shard(id: &str, store: &Arc<AuditStore>) -> ShardInput {
    ShardInput {
        id: id.to_string(),
        store: store.clone(),
    }
}

/// 跨 active + 两个归档、`limit=2` 的全量遍历必须严格等于全序结果：
/// 不重、不漏、顺序与 `(TimeMs DESC, id DESC, shard DESC)` 一致。
#[tokio::test]
async fn full_walk_across_three_shards_is_lossless() {
    let (pa, pb, pc) = (
        temp_db_path("active"),
        temp_db_path("oct"),
        temp_db_path("sep"),
    );
    let active = make_db(&pa).await;
    let oct = make_db(&pb).await;
    let sep = make_db(&pc).await;

    // active：12 月
    insert(&active, 5, 120, "chat.completions").await;
    insert(&active, 3, 120, "chat.completions").await;
    insert(&active, 9, 110, "chat.completions").await;
    // 10 月归档
    insert(&oct, 5, 100, "chat.completions").await;
    insert(&oct, 7, 95, "chat.completions").await;
    insert(&oct, 2, 70, "chat.completions").await;
    // 9 月归档
    insert(&sep, 4, 60, "chat.completions").await;
    insert(&sep, 1, 60, "chat.completions").await;

    let archives = vec![shard("record_202610", &oct), shard("record_202609", &sep)];
    let got = walk_all(&active, &archives, 2, &ListParams::default()).await;

    let expected = vec![
        (120, 5, "active".to_string()),
        (120, 3, "active".to_string()),
        (110, 9, "active".to_string()),
        (100, 5, "record_202610".to_string()),
        (95, 7, "record_202610".to_string()),
        (70, 2, "record_202610".to_string()),
        (60, 4, "record_202609".to_string()),
        (60, 1, "record_202609".to_string()),
    ];
    assert_eq!(got, expected, "全量遍历的顺序或内容与全序不一致");
    assert_eq!(got.len(), 8, "不得重复也不得遗漏");

    drop((active, oct, sep));
    for p in [pa, pb, pc] {
        let _ = std::fs::remove_file(p);
    }
}

/// 多值 `type` 筛选（b790 起支持逗号分隔）必须对**每一页**都生效，
/// 且与"分别单值遍历后合并"的结果集一致。
#[tokio::test]
async fn multi_value_type_filter_applies_to_every_page() {
    let (pa, pb) = (temp_db_path("m_active"), temp_db_path("m_oct"));
    let active = make_db(&pa).await;
    let oct = make_db(&pb).await;

    // 每页 2 条，混排三种类型，确保类型交错出现在不同页
    insert(&active, 1, 300, "chat.completions").await;
    insert(&active, 2, 299, "responses").await;
    insert(&active, 3, 298, "embeddings").await;
    insert(&active, 4, 297, "anthropic.messages").await;
    insert(&oct, 1, 296, "chat.completions").await;
    insert(&oct, 2, 295, "responses").await;
    insert(&oct, 3, 294, "embeddings").await;
    insert(&oct, 4, 293, "anthropic.messages").await;

    let archives = vec![shard("record_202610", &oct)];

    let multi = walk_all(
        &active,
        &archives,
        2,
        &ListParams {
            type_: Some("chat.completions,anthropic.messages".to_string()),
            ..Default::default()
        },
    )
    .await;

    // 只应出现被选中的两种类型
    assert_eq!(multi.len(), 4, "多值筛选应命中 4 条，实际 {multi:?}");
    for (time_ms, _id, _shard) in &multi {
        assert!(
            [297, 300, 293, 296].contains(time_ms),
            "非目标类型的记录混入：time_ms={time_ms}"
        );
    }

    // 与两个单值遍历的并集一致
    let mut single: Vec<(i64, i64, String)> = Vec::new();
    for t in ["chat.completions", "anthropic.messages"] {
        let mut v = walk_all(
            &active,
            &archives,
            3,
            &ListParams {
                type_: Some(t.to_string()),
                ..Default::default()
            },
        )
        .await;
        single.append(&mut v);
    }
    single.sort();
    let mut multi_sorted = multi.clone();
    multi_sorted.sort();
    assert_eq!(multi_sorted, single, "多值筛选结果应等于各单值结果的并集");

    // 方括号写法等价
    let bracketed = walk_all(
        &active,
        &archives,
        2,
        &ListParams {
            type_: Some("[chat.completions,anthropic.messages]".to_string()),
            ..Default::default()
        },
    )
    .await;
    let mut bracketed_sorted = bracketed;
    bracketed_sorted.sort();
    assert_eq!(bracketed_sorted, multi_sorted, "方括号与逗号写法必须等价");

    drop((active, oct));
    for p in [pa, pb] {
        let _ = std::fs::remove_file(p);
    }
}

/// 同一 `(TimeMs, id)` 在两个分片同时存在时（月度滚动瞬间的真实形态），
/// 游标必须靠 `shard` 决胜：同一行只出现一次，且整体仍然覆盖全部数据。
#[tokio::test]
async fn duplicate_time_and_id_across_shards_uses_shard_tiebreak() {
    let (pa, pb) = (temp_db_path("t_active"), temp_db_path("t_oct"));
    let active = make_db(&pa).await;
    let oct = make_db(&pb).await;

    // 滚动窗口：同一条记录在两边都可见
    insert(&active, 5, 100, "chat.completions").await;
    insert(&oct, 5, 100, "chat.completions").await;
    insert(&active, 3, 100, "chat.completions").await;
    insert(&active, 9, 90, "chat.completions").await;

    let archives = vec![shard("record_202610", &oct)];
    let got = walk_all(&active, &archives, 1, &ListParams::default()).await;

    // 全是 limit=1 翻页，最容易暴露游标取舍错误
    let expected = vec![
        (100, 5, "record_202610".to_string()),
        (100, 5, "active".to_string()),
        (100, 3, "active".to_string()),
        (90, 9, "active".to_string()),
    ];
    assert_eq!(got, expected, "shard 决胜失败：顺序错误或重复/遗漏");

    drop((active, oct));
    for p in [pa, pb] {
        let _ = std::fs::remove_file(p);
    }
}

/// 月度滚动瞬间的真实形态：`fs::rename` 完成后到 `app_state.db` 换新之间，
/// 同一份文件会被**同时**当作 active 与归档查询（[rotation.rs:138-160]）。
///
/// 查询层的结论：它**不做跨分片去重**——同一条逻辑记录会以两个 `shard` 各出现一次。
/// 因此导出适配层必须按 `(TimeMs, id)` 去重（这两个字段在 rename 前后不变），
/// 只靠"固定分片快照"并不能消除这种重叠。
#[tokio::test]
async fn rotation_overlap_exposes_same_record_twice_so_export_must_dedup() {
    let (pa, pb) = (temp_db_path("r_active"), temp_db_path("r_oct"));
    let active = make_db(&pa).await;
    let oct = make_db(&pb).await;

    // 滚动重叠窗口：同一批记录在 active 与归档里同时可见
    for (id, t) in [(5, 100), (3, 100), (9, 90)] {
        insert(&active, id, t, "chat.completions").await;
        insert(&oct, id, t, "chat.completions").await;
    }

    let archives = vec![shard("record_202610", &oct)];
    let got = walk_all(&active, &archives, 2, &ListParams::default()).await;

    // 每条逻辑记录出现两次（shard 不同），这就是重叠窗口的可见结果
    assert_eq!(got.len(), 6, "重叠窗口下查询层不去重：{got:?}");
    let mut by_identity: Vec<(i64, i64)> = got.iter().map(|(t, i, _)| (*t, *i)).collect();
    by_identity.sort();
    assert_eq!(
        by_identity,
        vec![(90, 9), (90, 9), (100, 3), (100, 3), (100, 5), (100, 5)],
        "同一 (TimeMs, id) 应各出现两次"
    );

    // 导出按 (TimeMs, id) 去重后，恰好覆盖一次
    let mut dedup = by_identity.clone();
    dedup.dedup();
    assert_eq!(dedup, vec![(90, 9), (100, 3), (100, 5)]);

    drop((active, oct));
    for p in [pa, pb] {
        let _ = std::fs::remove_file(p);
    }
}

#[tokio::test]
async fn export_prefers_ordered_index_only_for_multiple_types() {
    let path = temp_db_path("export_plan");
    let store = make_db(&path).await;
    for (id, kind) in [
        "chat.completions",
        "responses",
        "anthropic.messages",
        "embeddings",
    ]
    .iter()
    .cycle()
    .take(16)
    .enumerate()
    {
        insert(&store, id as i64 + 1, 100 + id as i64 / 3, kind).await;
    }
    for (types, index, count) in [
        ("chat.completions", "idx_records_type_time", 4),
        (
            "chat.completions,anthropic.messages,responses",
            "idx_records_time",
            12,
        ),
    ] {
        let mut params = ListParams {
            from: Some(100),
            to: Some(106),
            type_: Some(types.into()),
            model: Some("test-model".into()),
            limit: Some(3),
            ..Default::default()
        };
        for mode in [QueryMode::Export, QueryMode::OrderedList] {
            let (filters, mut binds) = filters_for(&params, mode);
            assert!(!build_filters(&params).0.contains("+Type"));
            binds.push(Value::Integer(4));
            let sql = format!("EXPLAIN QUERY PLAN SELECT {LIST_COLS} FROM records{filters} ORDER BY TimeMs DESC, id DESC LIMIT ?");
            let plan = store
                .query(sql, binds)
                .await
                .unwrap()
                .iter()
                .map(|r| r.get_str(3).unwrap())
                .collect::<Vec<_>>()
                .join("; ");
            eprintln!("{types}: {plan}");
            assert!(plan.contains(index) && !plan.contains("SORTER"), "{plan}");
        }
        let mut seen = 0;
        loop {
            let (expected, next, total, exact) =
                query_records_multi(&store, &[], &params).await.unwrap();
            let (items, active_next, active_total, active_exact) =
                query_records_active(&store, &params).await.unwrap();
            let (actual, cursor, _, _) =
                query_records_multi_opts(&store, &[], &params, QueryMode::Export)
                    .await
                    .unwrap();
            assert_eq!(actual, expected);
            assert_eq!(cursor, next);
            assert_eq!(total, count as i64);
            assert!(exact);
            assert_eq!((active_total, active_exact), (total, exact));
            assert_eq!(
                active_next
                    .as_deref()
                    .and_then(parse_cursor)
                    .map(|c| (c.time_ms, c.id)),
                next.as_deref()
                    .and_then(parse_cursor)
                    .map(|c| (c.time_ms, c.id))
            );
            assert_eq!(
                items,
                expected
                    .into_iter()
                    .map(|mut item| {
                        item.as_object_mut().unwrap().remove("shard");
                        item
                    })
                    .collect::<Vec<_>>()
            );
            seen += actual.len();
            assert!(seen <= count);
            if cursor.is_none() {
                break;
            }
            params.cursor = cursor;
        }
        assert_eq!(seen, count);
    }
    drop(store);
    let _ = std::fs::remove_file(path);
}

#[test]
fn ordered_panel_filters_require_a_bounded_non_search_window() {
    let mut params = ListParams {
        type_: Some("chat.completions,responses".into()),
        from: Some(100),
        ..Default::default()
    };
    assert!(!filters_for(&params, QueryMode::OrderedList)
        .0
        .contains("+Type"));
    params.to = Some(200);
    let (ordered, binds) = filters_for(&params, QueryMode::OrderedList);
    let (normal, original_binds) = build_filters(&params);
    assert_eq!(ordered.replace("+Type", "Type"), normal);
    assert_eq!(binds, original_binds);
    params.q = Some("search".into());
    assert_eq!(
        filters_for(&params, QueryMode::OrderedList),
        build_filters(&params)
    );
}
