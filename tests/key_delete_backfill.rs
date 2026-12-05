//! Acceptance coverage for key-only delete evidence backfill.
//!
//! These tests exercise the public service API end to end: a change source that
//! emits deletes carrying only the primary key must be classified with the
//! version-pinned pre-commit snapshot where possible, must fall back to
//! conservative invalidation when the snapshot is reclaimed or the key is
//! reused, and replay must be deterministic and watermark-idempotent.

use cachedialect::changefeed::{KeyDeleteEvent, KeyDeleteEvidence, RowChange, TransactionBatch};
use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, WriteOp};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

fn service() -> CacheDialect {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "users",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("age", ColumnType::Int, false),
                Column::new("name", ColumnType::Text, false),
                Column::new("note", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service
        .transact(vec![
            WriteOp::upsert("users", user(1, 20, "a", "x")),
            WriteOp::upsert("users", user(2, 40, "b", "y")),
            WriteOp::upsert("users", user(3, 17, "c", "z")),
        ])
        .unwrap();
    service
}

fn user(id: i64, age: i64, name: &str, note: &str) -> cachedialect::engine::Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn range_sql() -> &'static str {
    "select id,name from users where age between 18 and 30 order by id"
}

/// Entry id for a query outcome: hits carry `cache_entry_id`; a miss that
/// published carries the id on the receipt.
fn entry_id(outcome: &cachedialect::engine::QueryOutcome) -> u64 {
    outcome
        .cache_entry_id
        .or_else(|| outcome.published.as_ref().map(|receipt| receipt.entry_id))
        .expect("query outcome should identify its cache entry")
}

/// Simulate the delete transaction committing in the local MVCC store at
/// `generation`/`sequence`, then return the key-only feed batch the change
/// source would emit for the same delete.
fn committed_key_delete_batch(
    service: &mut CacheDialect,
    key: Value,
    transaction_id: u64,
    sequence: u64,
    generation: u64,
) -> TransactionBatch {
    service
        .database_mut()
        .apply(
            transaction_id,
            sequence,
            vec![WriteOp::delete("users", key.clone())],
        )
        .unwrap();
    KeyDeleteEvent::new("users", key, transaction_id, sequence, generation).to_batch()
}

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "cachedialect-keydel-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn key_only_delete_of_outside_row_is_ignored_without_table_wide_invalidation() {
    let mut service = service();
    let sql = range_sql();
    let first = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!first.cache_hit);
    assert_eq!(first.rows.len(), 1);
    let entry_id = entry_id(&first);

    let stats_before = service.stats();
    let batch = committed_key_delete_batch(
        &mut service,
        Value::Int(2), // age 40: outside [18,30]
        2,
        2,
        2,
    );
    let outcome = service.apply_feed_batch(batch).unwrap();

    // The backfill is pinned to the old-read version (generation 1) and found
    // the exact row version that the delete transaction read.
    assert_eq!(outcome.enrichment.resolutions.len(), 1);
    let resolution = &outcome.enrichment.resolutions[0];
    assert_eq!(resolution.evidence, KeyDeleteEvidence::VersionSnapshot);
    assert_eq!(resolution.old_read_generation, 1);
    assert_eq!(resolution.resolved_generation, Some(1));
    assert_eq!(resolution.key, "i:2");
    assert_eq!(outcome.enrichment.attached_images(), 1);
    assert_eq!(outcome.enrichment.conservative(), 0);

    // Per-entry decision: the cached range entry is examined and ignored.
    assert_eq!(outcome.cache_report.examined_decisions, 1);
    assert!(outcome.cache_report.invalidated_entries.is_empty());
    assert_eq!(
        outcome.cache_report.ignored_entries,
        BTreeSet::from([entry_id])
    );
    assert_eq!(service.cache().feed_watermark(), 2);
    assert_eq!(service.consumer_mut().next_sequence(), 3);

    let stats_after = service.stats();
    assert_eq!(
        stats_after.invalidations, stats_before.invalidations,
        "an outside-range key delete must not retire the entry"
    );

    // The entry still serves the cached result.
    let hit = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(hit.cache_hit);
    assert_eq!(hit.rows.len(), 1);

    // Replaying the same delete returns the same conclusion and does not move
    // the watermark or touch candidate statistics again.
    let examined_before_replay = service.stats().examined_candidates;
    let replay = service
        .apply_feed_batch(KeyDeleteEvent::new("users", Value::Int(2), 2, 2, 2).to_batch())
        .unwrap();
    assert!(replay.cache_report.duplicate);
    assert_eq!(
        replay.cache_report.ignored_entries,
        outcome.cache_report.ignored_entries
    );
    assert!(replay.cache_report.invalidated_entries.is_empty());
    assert_eq!(service.cache().feed_watermark(), 2);
    assert_eq!(service.stats().examined_candidates, examined_before_replay);
    assert!(service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn key_only_delete_of_matching_row_invalidates_and_refreshes_result() {
    let mut service = service();
    let sql = range_sql();
    let first = service.query(sql, &[], CacheMode::Use).unwrap();
    assert_eq!(first.rows.len(), 1);
    let entry_id = entry_id(&first);

    let batch = committed_key_delete_batch(&mut service, Value::Int(1), 2, 2, 2);
    let outcome = service.apply_feed_batch(batch).unwrap();
    assert_eq!(outcome.enrichment.attached_images(), 1);
    assert_eq!(
        outcome.cache_report.invalidated_entries,
        BTreeSet::from([entry_id])
    );
    assert_eq!(outcome.cache_report.ignored_entries.len(), 0);
    assert_eq!(service.stats().invalidations, 1);

    let refreshed = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!refreshed.cache_hit);
    // id=1 (age 20) was the only row in [18,30]; it is now deleted.
    assert!(refreshed.rows.is_empty());
}

#[test]
fn key_only_delete_decides_each_query_entry_independently() {
    let mut service = service();
    let range = range_sql();
    let all = "select id from users where age >= 0 order by id";
    let range_out = service.query(range, &[], CacheMode::Use).unwrap();
    let all_out = service.query(all, &[], CacheMode::Use).unwrap();
    let range_entry = entry_id(&range_out);
    let all_entry = entry_id(&all_out);
    assert_ne!(range_entry, all_entry);

    // id=2 is age 40: outside the 18..30 range but inside age >= 0.
    let batch = committed_key_delete_batch(&mut service, Value::Int(2), 2, 2, 2);
    let outcome = service.apply_feed_batch(batch).unwrap();

    assert_eq!(
        outcome.cache_report.invalidated_entries,
        BTreeSet::from([all_entry])
    );
    assert_eq!(
        outcome.cache_report.ignored_entries,
        BTreeSet::from([range_entry])
    );

    assert!(service.query(range, &[], CacheMode::Use).unwrap().cache_hit);
    let refreshed_all = service.query(all, &[], CacheMode::Use).unwrap();
    assert!(!refreshed_all.cache_hit);
    let ids: Vec<i64> = refreshed_all
        .rows
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Int(id)) => *id,
            other => panic!("unexpected id {other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![1, 3]);
}

#[test]
fn reclaimed_snapshot_forces_conservative_invalidation_of_table_entries() {
    let mut service = service();
    let range = range_sql();
    let all = "select id from users where age >= 0 order by id";
    let range_entry = entry_id(&service.query(range, &[], CacheMode::Use).unwrap());
    let all_entry = entry_id(&service.query(all, &[], CacheMode::Use).unwrap());

    // Delete id=3 (age 17) and reclaim the old row version via compaction.
    let batch = committed_key_delete_batch(&mut service, Value::Int(3), 2, 2, 2);
    let removed = service.database_mut().compact_before(2);
    assert!(
        removed >= 1,
        "compaction should drain the pre-delete version"
    );

    let outcome = service.apply_feed_batch(batch).unwrap();
    assert_eq!(outcome.enrichment.conservative(), 1);
    let resolution = &outcome.enrichment.resolutions[0];
    assert_eq!(resolution.evidence, KeyDeleteEvidence::Conservative);
    assert!(
        resolution.reason.unwrap_or_default().contains("reclaim")
            || resolution.reason.unwrap_or_default().contains("tombstone"),
        "unexpected conservative reason: {:?}",
        resolution.reason
    );

    // Both cached queries on `users` must be retired conservatively.
    assert_eq!(
        outcome.cache_report.invalidated_entries,
        BTreeSet::from([range_entry, all_entry])
    );
    assert_eq!(outcome.cache_report.examined_decisions, 2);
    assert!(!service.query(range, &[], CacheMode::Use).unwrap().cache_hit);
    assert!(!service.query(all, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn reused_primary_key_forces_conservative_even_when_new_row_is_outside_predicate() {
    let mut service = service();
    let sql = range_sql();
    let entry_id = entry_id(&service.query(sql, &[], CacheMode::Use).unwrap());

    // id=1 is deleted (generation 2) and then reused by a completely different
    // row (age 40, generation 3) which is itself deleted (generation 4).
    service
        .database_mut()
        .apply(2, 2, vec![WriteOp::delete("users", Value::Int(1))])
        .unwrap();
    service
        .database_mut()
        .apply(
            3,
            3,
            vec![WriteOp::upsert("users", user(1, 40, "reused", "r"))],
        )
        .unwrap();
    service
        .database_mut()
        .apply(4, 4, vec![WriteOp::delete("users", Value::Int(1))])
        .unwrap();

    // The key-only source event for the final delete uses feed sequence 2
    // (the cache consumer has only seen the seed sequence 1) but stamps the
    // delete commit generation 4, so the old-read pin is generation 3 where
    // the reused incarnation is visible.
    let batch = KeyDeleteEvent::new("users", Value::Int(1), 4, 2, 4).to_batch();
    let outcome = service.apply_feed_batch(batch).unwrap();

    assert_eq!(outcome.enrichment.conservative(), 1);
    let resolution = &outcome.enrichment.resolutions[0];
    assert_eq!(resolution.evidence, KeyDeleteEvidence::Conservative);
    assert!(
        resolution.reason.unwrap_or_default().contains("reused"),
        "expected reuse reason, got {:?}",
        resolution.reason
    );
    assert_eq!(resolution.old_read_generation, 3);
    assert_eq!(resolution.resolved_generation, Some(3));

    // A precise image would have shown age 40 outside [18,30] and kept the
    // entry; reuse ambiguity instead mandates conservative invalidation.
    assert_eq!(
        outcome.cache_report.invalidated_entries,
        BTreeSet::from([entry_id])
    );
    assert_eq!(service.cache().feed_watermark(), 2);

    // Replay stays a duplicate and cannot move the watermark again.
    let replay = service
        .apply_feed_batch(KeyDeleteEvent::new("users", Value::Int(1), 4, 2, 4).to_batch())
        .unwrap();
    assert!(replay.cache_report.duplicate);
    assert_eq!(service.cache().feed_watermark(), 2);
    assert_eq!(service.stats().invalidations, 1);
}

#[test]
fn one_call_feed_key_delete_derives_coordinates_and_classifies_precisely() {
    let mut service = service();
    let sql = range_sql();
    let entry_id = entry_id(&service.query(sql, &[], CacheMode::Use).unwrap());

    // id=2 (age 40) is outside the cached range; the one-call API derives
    // sequence 2 and commit generation 2 (old-read pin 1) from watermarks.
    let outcome = service.feed_key_delete("users", Value::Int(2)).unwrap();
    assert_eq!(outcome.enrichment.attached_images(), 1);
    assert_eq!(
        outcome.cache_report.ignored_entries,
        BTreeSet::from([entry_id])
    );
    assert!(outcome.cache_report.invalidated_entries.is_empty());
    assert!(service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);

    // A second key delete for the matching row retires the entry.
    let outcome = service.feed_key_delete("users", Value::Int(1)).unwrap();
    assert_eq!(
        outcome.cache_report.invalidated_entries,
        BTreeSet::from([entry_id])
    );
}

#[test]
fn checkpoint_save_and_load_restores_feed_watermark() {
    let mut service = service();
    service.query(range_sql(), &[], CacheMode::Use).unwrap();
    let batch = committed_key_delete_batch(&mut service, Value::Int(2), 2, 2, 2);
    service.apply_feed_batch(batch).unwrap();
    assert_eq!(service.consumer_mut().next_sequence(), 3);

    let dir = temp_dir("checkpoint");
    let path = dir.join("feed.checkpoint");
    service.save_feed_checkpoint(&path).unwrap();

    let loaded = cachedialect::changefeed::load_checkpoint(&path).unwrap();
    assert_eq!(loaded.next_sequence, 3);
    assert_eq!(loaded.database_generation, 2);
    assert_eq!(loaded.last_transaction_id, Some(2));

    service.load_feed_checkpoint(&path).unwrap();
    assert_eq!(service.consumer_mut().next_sequence(), 3);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn plain_key_only_row_change_constructor_is_imaged_less_and_goes_conservative() {
    // The low-level constructor used by integrations that build batches
    // directly must still be safe: imageless deletes invalidate rather than
    // being ignored.
    let mut service = service();
    let sql = range_sql();
    let entry_id = entry_id(&service.query(sql, &[], CacheMode::Use).unwrap());

    let change = RowChange::delete_key("users", "i:1");
    let batch = TransactionBatch {
        transaction_id: 50,
        sequence: 2,
        generation: 2,
        changes: vec![change],
    };
    // No snapshot backfill is performed by the raw consumer path; the service
    // feed API always backfills, so drive the low-level entry point directly
    // to exercise the imageless conservative classification guarantee.
    let report = service.apply_raw_batch(&batch).unwrap();
    assert_eq!(report.invalidated_entries, BTreeSet::from([entry_id]));
    assert!(report.ignored_entries.is_empty());
}
