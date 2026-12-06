//! Specification tests for interactive transactions:
//! staged writes, read-your-writes, snapshot isolation, per-row net folding,
//! net-zero/no-op commits without cache invalidation, optimistic read-conflict
//! reporting, one contiguous feed batch per commit and cache isolation.

use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, ServiceError, TransactionError, WriteOp};
use std::collections::BTreeMap;

fn service() -> CacheDialect {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "users",
            "id",
            vec![
                cachedialect::engine::Column::new(
                    "id",
                    cachedialect::engine::ColumnType::Int,
                    false,
                ),
                cachedialect::engine::Column::new(
                    "age",
                    cachedialect::engine::ColumnType::Int,
                    false,
                ),
                cachedialect::engine::Column::new(
                    "name",
                    cachedialect::engine::ColumnType::Text,
                    false,
                ),
                cachedialect::engine::Column::new(
                    "note",
                    cachedialect::engine::ColumnType::Text,
                    true,
                ),
            ],
        )
        .unwrap();
    service
        .transact(vec![
            WriteOp::upsert("users", user(1, 20, "a", "x")),
            WriteOp::upsert("users", user(2, 40, "b", "y")),
        ])
        .unwrap();
    service
}

fn user(id: i64, age: i64, name: &str, note: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn age_of(service: &mut CacheDialect, id: i64) -> i64 {
    let outcome = service
        .query(
            "select age from users where id = $1",
            &[Value::Int(id)],
            CacheMode::Bypass,
        )
        .unwrap();
    match outcome.rows[0].get("age") {
        Some(Value::Int(age)) => *age,
        other => panic!("unexpected age row for {id}: {other:?}"),
    }
}

#[test]
fn tx_reads_own_writes_but_other_views_see_only_committed() {
    let mut service = service();
    let mut tx = service.begin_transaction();
    tx.write(WriteOp::upsert("users", user(1, 99, "a", "x")));

    // Read-your-writes through the handle.
    let inside = tx
        .query(
            "select id,age,name from users where id = $1",
            &[Value::Int(1)],
        )
        .unwrap();
    assert!(!inside.cache_hit);
    assert!(inside.published.is_none());
    assert_eq!(inside.rows.len(), 1);
    assert_eq!(inside.rows[0].get("age"), Some(&Value::Int(99)));

    // The row-list shortcut sees the same staged value.
    let rows = tx
        .query_rows("select age from users where id = 1", &[])
        .unwrap();
    assert_eq!(rows[0].get("age"), Some(&Value::Int(99)));

    // Other read views (bypass and cached path) cannot see staged data.
    assert_eq!(age_of(&mut service, 1), 20);
    let outside = service
        .query("select age from users where id = 1", &[], CacheMode::Use)
        .unwrap();
    assert_eq!(outside.rows[0].get("age"), Some(&Value::Int(20)));

    // Commit through the handle style `tx.commit(&mut service)`.
    let outcome = tx.commit(&mut service).unwrap();
    assert_eq!(outcome.transaction_id, 2);
    assert_eq!(outcome.sequence, 2);
    assert_eq!(outcome.generation, 2);
    assert_eq!(outcome.changes, 1);
    assert_eq!(service.cache().feed_watermark(), 2);
    assert_eq!(age_of(&mut service, 1), 99);
}

#[test]
fn rollback_discards_staged_changes_without_feed_or_cache_effect() {
    let mut service = service();
    let publishes_before = service.stats().publishes;
    let sequence_before = service.consumer_mut().next_sequence();

    let mut tx = service.begin(); // alias
    tx.write(WriteOp::upsert("users", user(1, 77, "a", "z")));
    let inside = tx
        .query("select age from users where id = 1", &[Value::Int(1)])
        .unwrap();
    assert_eq!(inside.rows[0].get("age"), Some(&Value::Int(77)));
    tx.rollback();
    assert_eq!(age_of(&mut service, 1), 20);

    // Service-style rollback alias also discards.
    let mut tx2 = service.begin_tx();
    tx2.upsert("users", user(2, 88, "b", "q"));
    service.rollback_transaction(tx2);
    assert_eq!(age_of(&mut service, 2), 40);

    assert_eq!(service.stats().publishes, publishes_before);
    assert_eq!(service.consumer_mut().next_sequence(), sequence_before);
    assert!(service.cache().feed_safe());
}

#[test]
fn repeated_edits_fold_to_net_zero_and_undo_causes_no_invalidation() {
    let mut service = service();
    let sql = "select id,name from users where age between 18 and 30 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let invalidations_before = service.stats().invalidations;
    let entries_before = service.cache().entries().count();

    let mut tx = service.begin_transaction();
    // Same row edited three times, ending exactly at the committed image.
    tx.write(WriteOp::upsert("users", user(1, 25, "a", "x")));
    tx.write(WriteOp::upsert("users", user(1, 21, "a", "x")));
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "x")));
    let inside = tx.query(sql, &[]).unwrap();
    assert_eq!(inside.rows.len(), 1); // only row 1 is in range while staged

    let outcome = service.commit_transaction(tx).unwrap();
    assert_eq!(outcome.changes, 0, "net-zero fold must produce no change");
    assert_eq!(outcome.sequence, 2);
    assert_eq!(service.stats().invalidations, invalidations_before);
    assert_eq!(service.cache().entries().count(), entries_before);

    // The warmed entry is still a hit.
    let after = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(after.cache_hit, "undo net change must not invalidate");
    assert_eq!(after.rows.len(), 1);
    assert_eq!(service.consumer_mut().next_sequence(), 3); // one batch consumed
}

#[test]
fn folded_unread_column_change_is_ignored_by_semantic_cache() {
    let mut service = service();
    let sql = "select id,name from users where age >= 18 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();

    let mut tx = service.begin_transaction();
    // Multiple edits to the unread `note` column fold to one net change.
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "n1")));
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "n2")));
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "final")));
    let outcome = tx.commit(&mut service).unwrap();

    assert_eq!(outcome.changes, 1);
    assert!(outcome.cache_report.invalidated_entries.is_empty());
    assert!(outcome.cache_report.ignored_entries.contains(&1));

    let cached = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(cached.cache_hit, "unread-column net change preserves entry");
    assert_eq!(age_of(&mut service, 1), 20);
    let note = service
        .query(
            "select note from users where id = 1",
            &[],
            CacheMode::Bypass,
        )
        .unwrap();
    assert_eq!(note.rows[0].get("note"), Some(&Value::Text("final".into())));
}

#[test]
fn folded_real_change_invalidates_once_and_net_zero_row_is_skipped() {
    let mut service = service();
    let sql = "select id,name from users where age between 18 and 30 order by id";
    let before = service.query(sql, &[], CacheMode::Use).unwrap();
    assert_eq!(before.rows.len(), 1);

    let mut tx = service.begin_transaction();
    // Row 1 wanders and returns: net zero for that row.
    tx.write(WriteOp::upsert("users", user(1, 21, "a", "x")));
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "x")));
    // Row 2 moves 40 -> 35 -> 28 -> 25: one folded range-entry change.
    tx.write(WriteOp::upsert("users", user(2, 35, "b", "y")));
    tx.write(WriteOp::upsert("users", user(2, 28, "b", "y")));
    tx.write(WriteOp::upsert("users", user(2, 25, "b", "y")));

    let inside = tx.query(sql, &[]).unwrap();
    assert_eq!(inside.rows.len(), 2, "tx sees its own folded range entry");

    let outcome = service.commit(tx).unwrap();
    assert_eq!(outcome.changes, 1, "only row 2 has a net change");
    let invalidated: Vec<u64> = outcome
        .cache_report
        .invalidated_entries
        .iter()
        .copied()
        .collect();
    assert_eq!(invalidated, vec![1]);

    let after = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(after.rows.len(), 2);
    assert_eq!(
        after
            .rows
            .iter()
            .map(|r| r.get("id").cloned().unwrap())
            .collect::<Vec<_>>(),
        vec![Value::Int(1), Value::Int(2)]
    );
}

#[test]
fn delete_then_reinsert_identical_row_is_net_noop() {
    let mut service = service();
    let sql = "select id from users where age >= 18";
    service.query(sql, &[], CacheMode::Use).unwrap();

    let mut tx = service.begin_transaction();
    tx.delete("users", Value::Int(2));
    tx.upsert("users", user(2, 40, "b", "y")); // restore exact committed image
    let outcome = tx.commit(&mut service).unwrap();

    assert_eq!(outcome.changes, 0);
    assert!(service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
    assert_eq!(age_of(&mut service, 2), 40);
}

#[test]
fn net_delete_emits_one_invalidating_batch_change() {
    let mut service = service();
    let sql = "select id from users where age >= 18";
    service.query(sql, &[], CacheMode::Use).unwrap();

    let mut tx = service.begin_transaction();
    tx.delete("users", Value::Int(2));
    let outcome = service.commit_transaction(tx).unwrap();
    assert_eq!(outcome.changes, 1);
    assert!(outcome.cache_report.invalidated_entries.contains(&1));

    let after = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(after.rows.len(), 1);
    assert_eq!(after.rows[0].get("id"), Some(&Value::Int(1)));
}

#[test]
fn read_row_rewritten_by_concurrent_commit_reports_conflict() {
    let mut service = service();
    let mut tx = service.begin_transaction();
    let read = tx
        .query("select id,age from users where id = $1", &[Value::Int(1)])
        .unwrap();
    assert_eq!(read.rows[0].get("age"), Some(&Value::Int(20)));

    // Another transaction commits while the first handle is still open.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 33, "a", "x"))])
        .unwrap();

    let error = tx.commit(&mut service).unwrap_err();
    let message = error.to_string();
    assert!(
        message.to_lowercase().contains("conflict"),
        "got: {message}"
    );
    match error {
        ServiceError::Transaction(TransactionError::Conflict {
            table,
            key,
            snapshot_generation,
            rewritten_generation,
        }) => {
            assert_eq!(table, "users");
            assert_eq!(key, "i:1");
            assert_eq!(snapshot_generation, 1);
            assert_eq!(rewritten_generation, 2);
        }
        other => panic!("expected Transaction conflict, got {other:?}"),
    }

    // The concurrent commit is the visible state; the aborted tx left nothing.
    assert_eq!(age_of(&mut service, 1), 33);
    assert!(service.cache().feed_safe());
    // The aborted commit consumed no feed sequence.
    assert_eq!(service.consumer_mut().next_sequence(), 3);

    // The service keeps working with contiguous sequences afterwards.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 34, "a", "x"))])
        .unwrap();
    assert_eq!(service.consumer_mut().next_sequence(), 4);
}

#[test]
fn range_read_conflict_detects_rewritten_observed_row() {
    let mut service = service();
    let sql = "select id,name from users where age between 18 and 30 order by id";
    let mut tx = service.begin_transaction();
    let read = tx.query(sql, &[]).unwrap();
    assert_eq!(read.rows.len(), 1);
    assert_eq!(read.rows[0].get("id"), Some(&Value::Int(1)));

    service
        .transact(vec![WriteOp::upsert("users", user(1, 22, "a", "x"))])
        .unwrap();
    let err = service.commit(tx).unwrap_err();
    assert!(err.to_string().contains("transaction conflict"));
}

#[test]
fn rewrite_of_row_not_in_read_set_does_not_conflict() {
    let mut service = service();
    let mut tx = service.begin_transaction();
    tx.query("select id,age from users where id = $1", &[Value::Int(1)])
        .unwrap();
    // The transaction also modifies the row it read (read-modify-write).
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "tx-note")));

    // Concurrent commit touches a different row.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 41, "b", "y"))])
        .unwrap();

    let outcome = tx.commit(&mut service).unwrap();
    assert_eq!(outcome.sequence, 3); // seed=1, concurrent=2, tx=3
    assert_eq!(outcome.changes, 1);
    assert_eq!(
        service
            .query(
                "select note from users where id = 1",
                &[],
                CacheMode::Bypass
            )
            .unwrap()
            .rows[0]
            .get("note"),
        Some(&Value::Text("tx-note".into()))
    );
    assert_eq!(age_of(&mut service, 2), 41);
    assert_eq!(service.consumer_mut().next_sequence(), 4);
}

#[test]
fn transaction_snapshot_stays_stable_under_concurrent_commits() {
    let mut service = service();
    let mut tx = service.begin_transaction();
    assert_eq!(
        tx.query("select age from users where id = 1", &[Value::Int(1)])
            .unwrap()
            .rows[0]
            .get("age"),
        Some(&Value::Int(20))
    );

    service
        .transact(vec![WriteOp::upsert("users", user(1, 50, "a", "x"))])
        .unwrap();

    // The handle keeps reading its pinned snapshot, not the new commit.
    assert_eq!(
        tx.query("select age from users where id = 1", &[Value::Int(1)])
            .unwrap()
            .rows[0]
            .get("age"),
        Some(&Value::Int(20))
    );
    let range = tx
        .query("select id,age from users where age >= 18 order by id", &[])
        .unwrap();
    let ages: Vec<(Value, Value)> = range
        .rows
        .iter()
        .map(|r| (r["id"].clone(), r["age"].clone()))
        .collect();
    assert_eq!(
        ages,
        vec![
            (Value::Int(1), Value::Int(20)),
            (Value::Int(2), Value::Int(40))
        ]
    );

    tx.rollback();
    assert_eq!(age_of(&mut service, 1), 50);
}

#[test]
fn transaction_queries_do_not_pollute_shared_cache() {
    let service = service();
    let entries_before = service.cache().entries().count();
    let stats_before = service.stats();
    let generation_before = service.cache().generation();
    let watermark_before = service.cache().feed_watermark();

    let mut tx = service.begin_transaction();
    tx.query("select id from users where age between 18 and 30", &[])
        .unwrap();
    tx.query("select id,name from users where id = $1", &[Value::Int(2)])
        .unwrap();
    tx.query_mode(
        "select id from users order by id limit 1",
        &[],
        CacheMode::Use,
    )
    .unwrap();
    tx.rollback();

    assert_eq!(service.cache().entries().count(), entries_before);
    let stats_after = service.stats();
    assert_eq!(stats_after.publishes, stats_before.publishes);
    assert_eq!(stats_after.hits, stats_before.hits);
    assert_eq!(stats_after.misses, stats_before.misses);
    assert_eq!(service.cache().generation(), generation_before);
    assert_eq!(service.cache().feed_watermark(), watermark_before);
}

#[test]
fn every_commit_is_one_contiguous_feed_batch() {
    let mut service = service();
    let mut expected_sequence = service.consumer_mut().next_sequence(); // 2

    for k in 0..3i64 {
        let mut tx = service.begin_transaction();
        tx.write(WriteOp::upsert(
            "users",
            user(1, 20, "a", &format!("note-{k}")),
        ));
        let outcome = service.commit(tx).unwrap();
        assert_eq!(outcome.sequence, expected_sequence);
        expected_sequence += 1;
        assert_eq!(service.consumer_mut().next_sequence(), expected_sequence);
    }
    assert_eq!(service.cache().feed_watermark(), 4);

    // A transaction touching two folded rows still advances the feed by one.
    let mut tx = service.begin_transaction();
    tx.write(WriteOp::upsert("users", user(1, 20, "a", "two-1")));
    tx.write(WriteOp::upsert("users", user(2, 40, "b", "two-2")));
    let outcome = service.commit_transaction(tx).unwrap();
    assert_eq!(outcome.sequence, expected_sequence); // 5
    assert_eq!(outcome.changes, 2);
    expected_sequence += 1;
    assert_eq!(service.consumer_mut().next_sequence(), expected_sequence); // 6
    assert_eq!(service.cache().feed_watermark(), expected_sequence - 1);
}

#[test]
fn closure_transaction_commits_on_ok_and_rolls_back_on_error() {
    let mut service = service();
    let outcome = service
        .transaction(|tx| {
            tx.write(WriteOp::upsert("users", user(1, 66, "a", "x")));
            tx.query("select age from users where id = 1", &[Value::Int(1)])
        })
        .unwrap();
    assert_eq!(outcome.rows[0].get("age"), Some(&Value::Int(66)));
    assert_eq!(age_of(&mut service, 1), 66);
    assert_eq!(service.consumer_mut().next_sequence(), 3); // seed + closure commit

    let error = service
        .with_transaction(
            |tx| -> Result<cachedialect::engine::QueryOutcome, ServiceError> {
                tx.write(WriteOp::upsert("users", user(2, 77, "b", "y")));
                Err(ServiceError::RequiredHitMiss)
            },
        )
        .unwrap_err();
    assert!(matches!(error, ServiceError::RequiredHitMiss));
    assert_eq!(age_of(&mut service, 2), 40);
    assert_eq!(service.consumer_mut().next_sequence(), 3); // failed closure: no batch
}

#[test]
fn service_style_transaction_methods_and_handle_aliases_work() {
    let mut service = service();

    let mut tx = service.begin_tx();
    service.transaction_write(&mut tx, WriteOp::upsert("users", user(1, 12, "a", "x")));
    let outcome = service
        .transaction_query(
            &mut tx,
            "select age from users where id = 1",
            &[Value::Int(1)],
        )
        .unwrap();
    assert_eq!(outcome.rows[0].get("age"), Some(&Value::Int(12)));
    let committed = service.commit_transaction(tx).unwrap();
    assert_eq!(committed.changes, 1);
    assert_eq!(age_of(&mut service, 1), 12);

    let mut tx2 = service.start_transaction();
    tx2.push(WriteOp::upsert("users", user(2, 13, "b", "y")));
    let rows = tx2
        .query_rows("select age from users where id = 2", &[Value::Int(2)])
        .unwrap();
    assert_eq!(rows[0].get("age"), Some(&Value::Int(13)));
    let committed2 = tx2.commit_with(&mut service).unwrap();
    assert_eq!(committed2.changes, 1);
    assert_eq!(age_of(&mut service, 2), 13);

    // Remaining naming aliases at least construct and discard handles.
    let tx3 = service.new_transaction();
    let tx4 = service.open_transaction();
    service.rollback(tx3);
    tx4.abort();
}

#[test]
fn old_read_view_still_uses_pre_commit_generation_after_tx_commit() {
    let mut service = service();
    let sql = "select id,name from users where age between 18 and 30 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let old_view = service.begin_read();

    let mut tx = service.begin_transaction();
    tx.write(WriteOp::upsert("users", user(2, 25, "b", "y")));
    let outcome = tx.commit(&mut service).unwrap();
    assert_eq!(outcome.changes, 1);

    // The fixed view from before the commit keeps its snapshot and cache hit.
    let old = service
        .query_at(sql, &[], CacheMode::Use, old_view)
        .unwrap();
    assert!(old.cache_hit);
    assert_eq!(old.rows.len(), 1);
    assert_eq!(old.rows[0].get("id"), Some(&Value::Int(1)));

    // The current generation sees the committed net change and misses.
    let current = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!current.cache_hit);
    assert_eq!(current.rows.len(), 2);
}

#[test]
fn empty_and_read_only_transactions_commit_one_empty_batch() {
    let mut service = service();
    assert_eq!(service.consumer_mut().next_sequence(), 2);

    // Completely empty transaction: still one contiguous batch boundary.
    let tx = service.begin_transaction();
    let outcome = tx.commit(&mut service).unwrap();
    assert_eq!(outcome.sequence, 2);
    assert_eq!(outcome.changes, 0);
    assert_eq!(outcome.cache_report.examined_decisions, 0);
    assert_eq!(service.consumer_mut().next_sequence(), 3);
    assert_eq!(service.cache().feed_watermark(), 2);

    // Read-only transaction records reads but has no net writes.
    let mut tx = service.begin_transaction();
    let read = tx
        .query("select id,age from users where age >= 18 order by id", &[])
        .unwrap();
    assert_eq!(read.rows.len(), 2);
    assert_eq!(tx.read_row_count(), 2);
    let outcome = service.commit_transaction(tx).unwrap();
    assert_eq!(outcome.sequence, 3);
    assert_eq!(outcome.changes, 0);
    assert_eq!(service.consumer_mut().next_sequence(), 4);
    assert_eq!(service.cache().feed_watermark(), 3);

    // Data is unchanged.
    assert_eq!(age_of(&mut service, 1), 20);
    assert_eq!(age_of(&mut service, 2), 40);
}

#[test]
fn transaction_with_invalid_net_row_reports_database_error_and_keeps_feed() {
    let mut service = service();
    let mut tx = service.begin_transaction();
    // Missing the non-null `age` column.
    let bad = BTreeMap::from([
        ("id".into(), Value::Int(1)),
        ("name".into(), Value::Text("x".into())),
        ("note".into(), Value::Text("n".into())),
    ]);
    tx.write(WriteOp::upsert("users", bad));
    let error = tx.commit(&mut service).unwrap_err();
    assert!(matches!(error, ServiceError::Database(_)));
    // No sequence was consumed by the failed apply and the feed stays safe.
    assert_eq!(service.consumer_mut().next_sequence(), 2);
    assert!(service.cache().feed_safe());
    assert_eq!(age_of(&mut service, 1), 20);
}
