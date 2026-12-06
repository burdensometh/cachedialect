//! End-to-end checks for the unified persistent receipt contract:
//! publication + transaction invalidation + feed reconcile share one journal,
//! three lifecycle states, predecessor/final coordinates, stale-publish
//! ordering, crash-after-commit reopen audit, v1/v2 compatibility, and
//! view-gated reclamation.

use cachedialect::cache::{load_cache_file, save_cache_file, write_v1_sample, CacheStore};
use cachedialect::changefeed::{load_checkpoint, save_checkpoint, Checkpoint};
use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::receipt::{ReceiptFault, ReceiptKind, ReceiptLog, ReceiptState};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let unique = DIR_COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "cachedialect-receipt-{label}-{}-{}-{unique}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&path).unwrap();
    path
}

fn user(id: i64, age: i64, name: &str, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn service_with_table() -> CacheDialect {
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
        ])
        .unwrap();
    service
}

const RANGE_SQL: &str = "select id,name from users where age between 18 and 30 order by id";

#[test]
fn durable_receipt_lifecycle_reopens_without_faking_return() {
    let dir = temp_dir("lifecycle");
    let path = dir.join("receipts.log");

    let committed_id;
    {
        let mut log = ReceiptLog::open(&path).unwrap();
        let planned = log.begin(ReceiptKind::Invalidation, 1, 1).unwrap();
        assert_eq!(planned.state, ReceiptState::NotStarted);
        let committed = log
            .commit(
                planned.id,
                2,
                2,
                cachedialect::receipt::ReceiptEffect::invalidation(42, 2, [7u64, 8]),
            )
            .unwrap();
        assert_eq!(committed.state, ReceiptState::Committed);
        assert_eq!(committed.predecessor_generation, 1);
        assert_eq!(committed.predecessor_watermark, 1);
        assert_eq!(committed.final_generation, 2);
        assert_eq!(committed.final_watermark, 2);
        assert_eq!(committed.effect.transaction_id, Some(42));
        assert_eq!(committed.effect.invalidated_entries, vec![7, 8]);
        committed_id = planned.id;
        // Drop the log here: the process "exits" after commit, before return.
    }

    // Reopen: the effect is auditable as Committed, never as Returned.
    {
        let mut reopened = ReceiptLog::open(&path).unwrap();
        let receipt = reopened.get(committed_id).expect("receipt survives reopen");
        assert_eq!(receipt.kind, ReceiptKind::Invalidation);
        assert_eq!(receipt.state, ReceiptState::Committed);
        assert!(receipt.committed_not_returned());
        let audit = reopened.audit();
        assert_eq!(audit.total, 1);
        assert_eq!(audit.committed, 1);
        assert_eq!(audit.returned, 0);
        assert_eq!(audit.not_started, 0);
        assert_eq!(audit.invalidation, 1);
        assert_eq!(audit.unreturned, vec![committed_id]);
        assert_eq!(audit.frontier_generation, 2);
        assert_eq!(audit.frontier_watermark, 2);
        assert!(audit.durable);

        // An explicit client acknowledgement is the only way to reach Returned.
        let returned = reopened.mark_returned(committed_id).unwrap();
        assert_eq!(returned.state, ReceiptState::Returned);
    }
    {
        let again = ReceiptLog::open(&path).unwrap();
        assert_eq!(again.state(committed_id), Some(ReceiptState::Returned));
        assert_eq!(again.audit().returned, 1);
        assert!(again.audit().unreturned.is_empty());
    }

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn crash_fault_after_commit_leaves_committed_record_on_reopen() {
    let dir = temp_dir("crash");
    let path = dir.join("receipts.log");

    let crash_id;
    {
        let mut log = ReceiptLog::open(&path).unwrap();
        log.set_fault(ReceiptFault::AfterCommit);
        let planned = log.begin(ReceiptKind::Publish, 3, 3).unwrap();
        crash_id = planned.id;
        let error = log
            .commit_publish(
                planned.id,
                3,
                3,
                cachedialect::receipt::ReceiptEffect::publish(99, 0x1234),
            )
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("receipt-committed-before-return"));
        // In-memory state already reflects the durable commit.
        assert_eq!(log.state(crash_id), Some(ReceiptState::Committed));
    }

    // A fresh process reopening the journal confirms the committed effect but
    // must not infer that the client received the result.
    let reopened = ReceiptLog::open(&path).unwrap();
    let receipt = reopened.get(crash_id).unwrap();
    assert_eq!(receipt.state, ReceiptState::Committed);
    assert_eq!(receipt.kind, ReceiptKind::Publish);
    assert_eq!(receipt.effect.entry_id, Some(99));
    assert_eq!(receipt.effect.key_hash, Some(0x1234));
    assert_eq!(reopened.unreturned_ids(), vec![crash_id]);

    // Replaying a torn partial tail line cannot destroy the good record.
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"R\tbroken\tpartial\tline\n")
        .unwrap();
    let recovered = ReceiptLog::open(&path).unwrap();
    assert_eq!(recovered.state(crash_id), Some(ReceiptState::Committed));

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn stale_publication_is_rejected_after_newer_invalidation() {
    let dir = temp_dir("ordering");
    let receipt_path = dir.join("receipts.log");
    let mut service = CacheDialect::with_receipt_log(&receipt_path).unwrap();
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
        ])
        .unwrap();

    // Hold an old read view at the seeded frontier (1,1) before any publication.
    let old_view = service.begin_read();
    assert_eq!((old_view.generation, old_view.feed_watermark), (1, 1));

    // A newer transaction commits invalidation/coordinate advance to (2,2).
    let invalidation = service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let inv_receipt = invalidation.receipt.clone().unwrap();
    assert_eq!(inv_receipt.kind, ReceiptKind::Invalidation);
    assert_eq!(inv_receipt.state, ReceiptState::Returned);
    assert_eq!(inv_receipt.predecessor_generation, 1);
    assert_eq!(inv_receipt.final_generation, 2);
    assert_eq!(inv_receipt.final_watermark, 2);

    // The late query executes against the old snapshot and must not publish:
    // the cache generation guard rejects it before any entry is installed,
    // and the unified receipt stays NotStarted.
    let stale = service
        .query_at(RANGE_SQL, &[], CacheMode::Use, old_view)
        .unwrap();
    assert!(!stale.cache_hit);
    let rejection = stale.publish_rejection.expect("stale publish rejected");
    assert!(rejection.contains("cannot publish"), "got: {rejection}");
    let stale_receipt = stale.receipt.expect("stale attempt has a receipt");
    assert_eq!(stale_receipt.kind, ReceiptKind::Publish);
    assert_eq!(stale_receipt.state, ReceiptState::NotStarted);
    assert_eq!(stale_receipt.predecessor_generation, 1);

    // No publication landed in the store, so no stale version can overwrite
    // the newer invalidation frontier.
    assert_eq!(service.stats().publishes, 0);
    assert!(service.stats().rejected_publishes >= 1);
    assert_eq!(service.cache().entries().count(), 0);

    // Reopen the journal: both committed operations are Returned, the stale
    // publication is still only NotStarted.
    let reopened = ReceiptLog::open(&receipt_path).unwrap();
    assert_eq!(reopened.state(inv_receipt.id), Some(ReceiptState::Returned));
    assert_eq!(
        reopened.state(stale_receipt.id),
        Some(ReceiptState::NotStarted)
    );
    let audit = reopened.audit();
    assert_eq!(audit.invalidation, 2); // seed tx + range-entry tx
    assert_eq!(audit.publish, 1); // the rejected stale plan
    assert_eq!(audit.not_started, 1);
    assert_eq!(audit.committed, 0);
    assert_eq!(audit.returned, 2);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn old_read_view_still_observes_pre_invalidation_entry_but_late_republish_is_guarded() {
    // Documents the boundary: a held old view may still hit the generation it
    // can see (fixed-reader semantics), while a publication from that same
    // stale frontier after a newer invalidation is refused by the contract
    // guard exercised directly.
    let mut log = ReceiptLog::new_in_memory();
    let stale_publish = log.begin(ReceiptKind::Publish, 1, 1).unwrap();
    let newer_invalidation = log
        .record_invalidation(
            (1, 1),
            (2, 2),
            cachedialect::receipt::ReceiptEffect::invalidation(2, 2, [1]),
        )
        .unwrap();
    assert_eq!(newer_invalidation.final_generation, 2);
    let error = log
        .commit_publish(
            stale_publish.id,
            2,
            2,
            cachedialect::receipt::ReceiptEffect::publish(1, 1),
        )
        .unwrap_err();
    assert!(matches!(
        error,
        cachedialect::receipt::ReceiptError::StalePublish { .. }
    ));
    assert_eq!(log.state(stale_publish.id), Some(ReceiptState::NotStarted));
}

#[test]
fn service_crash_window_reopen_audit_confirms_effect_not_client_ack() {
    let dir = temp_dir("service-crash");
    let receipt_path = dir.join("receipts.log");
    let mut service = CacheDialect::with_receipt_log(&receipt_path).unwrap();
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
        ])
        .unwrap();
    let published = service
        .query(RANGE_SQL, &[], CacheMode::Use)
        .unwrap()
        .published
        .unwrap();

    // Schedule a crash in the commit/return window of the invalidation.
    service.set_receipt_fault(ReceiptFault::AfterCommit);
    let error = service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("receipt-committed-before-return"));

    // The cache effect itself is committed in the live service.
    let entry = service
        .cache()
        .entries()
        .find(|e| e.id == published.entry_id)
        .unwrap();
    assert_eq!(entry.invalidated_generation, Some(2));

    // Reopen the durable contract exactly as a restarted process would.
    let mut reopened = service.reopen_receipt_log().unwrap();
    let audit = reopened.audit();
    let unreturned: Vec<&cachedialect::receipt::Receipt> = audit
        .unreturned
        .iter()
        .map(|id| reopened.get(*id).unwrap())
        .collect();
    assert_eq!(unreturned.len(), 1);
    let crash_receipt = unreturned[0];
    assert_eq!(crash_receipt.kind, ReceiptKind::Invalidation);
    assert_eq!(crash_receipt.state, ReceiptState::Committed);
    assert_eq!(crash_receipt.predecessor_generation, 1);
    assert_eq!(crash_receipt.final_generation, 2);
    assert_eq!(crash_receipt.final_watermark, 2);
    assert!(crash_receipt
        .effect
        .invalidated_entries
        .contains(&published.entry_id));

    // A restarted audit can confirm the invalidation effect ...
    assert_eq!(audit.committed, 1);
    assert_eq!(audit.returned, 2); // seed invalidation + publish
                                   // ... but it must not claim the crashed transaction was returned.
    assert!(!reopened.iter().any(|r| r.kind == ReceiptKind::Invalidation
        && r.final_generation == 2
        && r.state == ReceiptState::Returned));

    // Operator/client acknowledgement after reopen closes the receipt honestly.
    let crash_id = crash_receipt.id;
    let acknowledged = reopened.mark_returned(crash_id).unwrap();
    assert_eq!(acknowledged.state, ReceiptState::Returned);
    let again = ReceiptLog::open(&receipt_path).unwrap();
    assert_eq!(again.state(crash_id), Some(ReceiptState::Returned));

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn reconcile_uses_same_contract_and_carries_coordinates() {
    let mut service = service_with_table();
    let receipt = service.reconcile_feed_tracked().unwrap();
    assert_eq!(receipt.kind, ReceiptKind::Reconcile);
    assert_eq!(receipt.state, ReceiptState::Returned);
    // Seed transaction advanced both coordinates to 1.
    assert_eq!(receipt.predecessor_generation, 1);
    assert_eq!(receipt.predecessor_watermark, 1);
    assert_eq!(receipt.final_generation, 1);
    assert_eq!(receipt.final_watermark, 1);
    let audit = service.receipt_audit();
    assert_eq!(audit.reconcile, 1);
    assert_eq!(audit.invalidation, 1);
    assert_eq!(audit.total, 2);

    // The historical signature still works and records another reconcile.
    service.reconcile_feed();
    assert_eq!(service.receipt_audit().reconcile, 2);
}

#[test]
fn reclamation_never_crosses_oldest_read_view_and_compacts_durably() {
    let dir = temp_dir("reclaim");
    let path = dir.join("receipts.log");
    let mut log = ReceiptLog::open(&path).unwrap();

    // Returned receipts at successive horizons.
    for gen in 1..=4u64 {
        log.record_publish(
            (gen - 1, gen - 1),
            (gen, gen),
            cachedialect::receipt::ReceiptEffect::publish(100 + gen, gen),
        )
        .unwrap();
    }
    // An unresolved (committed, unreturned) receipt at old coordinates must
    // survive any reclamation.
    let unresolved = log.begin(ReceiptKind::Reconcile, 1, 1).unwrap();
    log.commit(
        unresolved.id,
        2,
        2,
        cachedialect::receipt::ReceiptEffect::reconcile(2, [7]),
    )
    .unwrap();

    // The oldest relevant read view sits at generation 3 / watermark 3.
    let view = cachedialect::cache::ReadView {
        generation: 3,
        feed_watermark: 3,
    };
    let report = log.reclaim_before_view(view).unwrap();
    // Only returned receipts strictly behind the view horizon are removed:
    // gen 1 and gen 2. The gen-3 receipt is at the horizon and retained.
    assert_eq!(report.removed.len(), 2);
    assert!(report.rewritten);
    assert!(log.get(unresolved.id).is_some());
    let remaining_gens: Vec<u64> = log
        .iter()
        .filter(|r| r.kind == ReceiptKind::Publish)
        .map(|r| r.final_generation)
        .collect();
    assert_eq!(remaining_gens, vec![3, 4]);

    // Compaction is durable and the rewritten journal replays correctly.
    let reopened = ReceiptLog::open(&path).unwrap();
    assert_eq!(reopened.len(), log.len());
    assert!(reopened.get(unresolved.id).is_some());
    assert_eq!(reopened.state(unresolved.id), Some(ReceiptState::Committed));
    assert_eq!(reopened.audit().returned, 2);

    // Reclaiming again at the same horizon is idempotent: receipts at the
    // horizon (gen 3) and newer (gen 4) are retained, and the unresolved
    // receipt is protected regardless of coordinates.
    let report = log
        .reclaim_before_view(cachedialect::cache::ReadView {
            generation: 3,
            feed_watermark: 3,
        })
        .unwrap();
    assert_eq!(report.removed, vec![]);

    // A service-level reclaim shares the horizon with retired cache entries.
    // The held old read view sits at generation 1, before the invalidating
    // transaction at generation 2: nothing may be reclaimed past that view.
    let mut service = service_with_table();
    let published = service
        .query(RANGE_SQL, &[], CacheMode::Use)
        .unwrap()
        .published
        .unwrap();
    let old_view = service.begin_read();
    assert_eq!(old_view.generation, 1);
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let report = service.reclaim_before_view(old_view).unwrap();
    assert!(
        report.removed.is_empty(),
        "receipts crossed the old read view"
    );
    assert_eq!(report.retired_cache_entries, 0);
    assert!(service
        .cache()
        .entries()
        .any(|e| e.id == published.entry_id));

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn legacy_v1_v2_cache_and_checkpoint_files_remain_readable_beside_receipts() {
    let dir = temp_dir("legacy");
    let v2 = dir.join("cache.v2");
    let mut service = service_with_table();
    service.query(RANGE_SQL, &[], CacheMode::Use).unwrap();
    save_cache_file(&v2, service.cache()).unwrap();

    let mut loaded_v2 = CacheStore::new();
    let report = load_cache_file(&v2, &mut loaded_v2).unwrap();
    assert_eq!(report.format_version, 2);
    assert!(report.imported_entries >= 1);
    assert_eq!(loaded_v2.stats().active_entries, 0); // conservative until refreshed

    let v1 = dir.join("cache.v1");
    write_v1_sample(&v1, "users", "legacy-select", &[user(1, 20, "a", "x")]).unwrap();
    let mut loaded_v1 = CacheStore::new();
    let report = load_cache_file(&v1, &mut loaded_v1).unwrap();
    assert_eq!(report.format_version, 1);
    assert_eq!(report.reusable_entries, 0);

    // Feed checkpoints v1 and v2 stay readable.
    let cp_v2 = dir.join("feed-v2.checkpoint");
    save_checkpoint(
        &cp_v2,
        &Checkpoint {
            version: 2,
            next_sequence: 7,
            database_generation: 6,
            last_transaction_id: Some(6),
        },
    )
    .unwrap();
    let loaded_cp = load_checkpoint(&cp_v2).unwrap();
    assert_eq!(loaded_cp.version, 2);
    assert_eq!(loaded_cp.next_sequence, 7);
    assert_eq!(loaded_cp.database_generation, 6);

    let cp_v1 = dir.join("feed-v1.checkpoint");
    fs::write(
        &cp_v1,
        "cachedialect-feed-v1\nnext=3\ngeneration=2\ntransaction=-\n",
    )
    .unwrap();
    let loaded_v1_cp = load_checkpoint(&cp_v1).unwrap();
    assert_eq!(loaded_v1_cp.version, 1);
    assert_eq!(loaded_v1_cp.next_sequence, 3);
    assert_eq!(loaded_v1_cp.last_transaction_id, None);

    // The new receipt journal coexists in the same directory.
    let receipt_path = dir.join("receipts.log");
    let mut log = ReceiptLog::open(&receipt_path).unwrap();
    log.record_publish(
        (1, 1),
        (1, 1),
        cachedialect::receipt::ReceiptEffect::publish(1, 2),
    )
    .unwrap();
    let reopened = ReceiptLog::open(&receipt_path).unwrap();
    assert_eq!(reopened.audit().returned, 1);

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn audit_snapshot_carries_receipt_counts_for_in_memory_service() {
    let mut service = service_with_table();
    service.query(RANGE_SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let snapshot = cachedialect::oracle::audit_cache(&service);
    assert_eq!(snapshot.receipts.total, 3); // seed invalidation, publish, invalidate
    assert_eq!(snapshot.receipts.returned, 3);
    assert_eq!(snapshot.receipts.committed, 0);
    assert_eq!(snapshot.receipts.invalidation, 2);
    assert_eq!(snapshot.receipts.publish, 1);
}

#[test]
fn receipt_store_aliases_and_short_methods_are_usable() {
    use cachedialect::receipt::{ReceiptContract, ReceiptJournal, ReceiptStore};

    let mut store = ReceiptStore::new_in_memory();
    let planned = store.start(ReceiptKind::Reconcile, 0, 0).unwrap();
    store
        .commit(
            planned.id,
            1,
            1,
            cachedialect::receipt::ReceiptEffect::reconcile(1, [1]),
        )
        .unwrap();
    store.ack(planned.id).unwrap();
    assert_eq!(store.state(planned.id), Some(ReceiptState::Returned));

    // The aliases name the same contract type and expose the same API.
    let _contract: ReceiptContract = ReceiptJournal::new_in_memory();

    let dir = temp_dir("aliases");
    let path = dir.join("alias-receipts.log");
    let via_load = ReceiptStore::load(&path).unwrap();
    assert!(via_load.durable());
    assert!(path.exists());
    fs::remove_dir_all(&dir).unwrap();
}
