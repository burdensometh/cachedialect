//! Behavioral tests for the query subscription feature described by the
//! task specification:
//!
//! - initial result at a contiguous confirmed read watermark;
//! - one notification per complete transaction that changes output;
//! - unread-column / duplicate / identical-output transactions stay silent;
//! - gaps pause the subscription; resume continues at the original watermark,
//!   reset explicitly re-baselines;
//! - reopen and ack loss preserve notification identity;
//! - subscriptions own independent positions and names cannot be preempted.

use cachedialect::subscription::{
    SubscriptionError, SubscriptionOutcome, SubscriptionStatus,
};
use cachedialect::{Subscription as RootSubscription};
use cachedialect::changefeed::TransactionBatch;
use cachedialect::engine::{CacheDialect, Column, ColumnType, Row, WriteOp};
use cachedialect::dialect::Value;
use std::collections::BTreeMap;
use std::fs;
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
        ])
        .unwrap();
    service
}

fn user(id: i64, age: i64, name: &str, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn id_row(id: i64) -> Row {
    BTreeMap::from([("id".into(), Value::Int(id))])
}

fn id_name_row(id: i64, name: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("name".into(), Value::Text(name.into())),
    ])
}

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "cachedialect-sub-{label}-{}-{}",
        std::process::id(),
        now()
    ));
    fs::create_dir_all(&path).unwrap();
    path
}

fn now() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

const RANGE_SQL: &str = "select id,name from users where age between 18 and 30 order by id";
const IDS_SQL: &str = "select id from users where age >= 18 order by id";

#[test]
fn initial_result_matches_contiguous_confirmed_watermark() {
    let mut service = service();
    let sub = service.subscribe(RANGE_SQL, &[]).unwrap();
    // Seed transaction is sequence/generation 1 and was fully confirmed.
    assert_eq!(sub.id, 1);
    assert_eq!(sub.watermark, 1);
    assert_eq!(sub.generation, 1);
    assert_eq!(sub.status, SubscriptionStatus::Active);
    assert!(sub.is_active());
    // Only user 1 (age 20) is in [18, 30]; user 2 is 40.
    assert_eq!(sub.rows, vec![id_name_row(1, "a")]);
    assert_eq!(sub.pending_count(), 0);

    // The root re-export and the module type are the same handle type.
    let root: RootSubscription = service.subscription(1).unwrap();
    assert_eq!(root.id, sub.id);
}

#[test]
fn parameterized_subscription_uses_bound_values() {
    let mut service = service();
    let sub = service
        .subscribe(
            "select id,name from users where age >= $1 and age <= $2 order by id",
            &[Value::Int(18), Value::Int(30)],
        )
        .unwrap();
    assert_eq!(sub.rows, vec![id_name_row(1, "a")]);
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let notification = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(notification.rows, vec![id_name_row(1, "a"), id_name_row(2, "b")]);
}

#[test]
fn one_notification_per_complete_transaction_that_changes_output() {
    let mut service = service();
    let sub = service.subscribe(RANGE_SQL, &[]).unwrap();

    // A transaction with two row changes, only one of which moves the result.
    // The batch is one complete transaction -> exactly one notification.
    service
        .transact(vec![
            WriteOp::upsert("users", user(1, 20, "a", "note-changed")),
            WriteOp::upsert("users", user(2, 25, "b", "y")),
        ])
        .unwrap();

    let first = service.poll_subscription(sub.id).unwrap().expect("notification");
    assert_eq!(first.id, 1);
    assert_eq!(first.subscription_id, sub.id);
    assert_eq!(first.sequence, 2);
    assert_eq!(first.transaction_id, 2);
    assert_eq!(first.generation, 2);
    assert_eq!(first.rows, vec![id_name_row(1, "a"), id_name_row(2, "b")]);
    // No further notification is queued; the delivered one is inflight until
    // acknowledged (a repeated poll redelivers the same identity).
    assert_eq!(service.subscription(sub.id).unwrap().queued, 0);
    let redelivered = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(redelivered.id, first.id);
    service.ack(sub.id, first.id).unwrap();

    // A second complete transaction changes the output again.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 17, "b", "y"))])
        .unwrap();
    let second = service.poll_subscription(sub.id).unwrap().expect("notification");
    assert_eq!(second.id, 2);
    assert_eq!(second.sequence, 3);
    assert_eq!(second.rows, vec![id_name_row(1, "a")]);
}

#[test]
fn unread_column_update_does_not_notify() {
    let mut service = service();
    let sub = service.subscribe(IDS_SQL, &[]).unwrap();
    // `note` is projected nowhere and appears in no predicate/order clause.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 20, "a", "brand new note"))])
        .unwrap();
    let report = service.feed_subscription_batch(&service.last_batch().unwrap().clone());
    // The wired fan-out already consumed the batch; redelivery is a duplicate.
    assert!(matches!(
        report.tick_for(sub.id),
        Some(SubscriptionOutcome::Duplicate { .. })
    ));
    assert!(service.poll_subscription(sub.id).unwrap().is_none());
}

#[test]
fn identical_output_is_suppressed_even_when_read_column_changes() {
    let mut service = service();
    let sub = service.subscribe(IDS_SQL, &[]).unwrap();
    assert_eq!(sub.rows, vec![id_row(1), id_row(2)]);

    // Predicate column `age` changes but both rows stay matching and the
    // projected `id` output is exactly the same sequence.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 21, "a", "x"))])
        .unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 39, "b", "y"))])
        .unwrap();
    assert!(service.drain_notifications(sub.id).unwrap().is_empty());

    // Only when a row actually leaves the result do we notify.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 17, "b", "y"))])
        .unwrap();
    let notification = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(notification.rows, vec![id_row(1)]);
    assert_eq!(notification.sequence, 4);
}

#[test]
fn duplicate_transaction_redelivery_produces_no_notification() {
    let mut service = service();
    let sub = service.subscribe(RANGE_SQL, &[]).unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let notification = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(notification.id, 1);

    // Redeliver the exact last batch to the same subscription.
    let batch = service.last_batch().unwrap().clone();
    let outcome = service
        .apply_subscription_batch(sub.id, &batch)
        .unwrap();
    assert!(matches!(
        outcome,
        SubscriptionOutcome::Duplicate {
            sequence: 2,
            transaction_id: 2
        }
    ));

    // The registry-wide redelivery reports the duplicate tick too.
    let report = service.redeliver_last_batch().unwrap();
    assert!(matches!(
        report.tick_for(sub.id),
        Some(SubscriptionOutcome::Duplicate { .. })
    ));

    // No new notification was queued; the unacked original is still redelivered
    // with its stable identity until acknowledged.
    let redelivered = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(redelivered.id, notification.id);
    service.acknowledge_subscription(sub.id, &redelivered).unwrap();
    assert!(service.poll_subscription(sub.id).unwrap().is_none());
}

#[test]
fn ack_loss_redelivers_same_notification_identity() {
    let mut service = service();
    let sub = service.subscribe(RANGE_SQL, &[]).unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();

    let first = service.poll(sub.id).unwrap().unwrap();
    // Simulate acknowledgement loss: poll again before acking.
    let again = service.poll(sub.id).unwrap().unwrap();
    assert_eq!(again.id, first.id);
    assert_eq!(again.identity(), first.identity());
    assert_eq!(again.rows, first.rows);

    service.ack(sub.id, first.id).unwrap();
    assert!(service.poll(sub.id).unwrap().is_none());

    // A later change gets the next monotonic identity.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 17, "b", "y"))])
        .unwrap();
    let next = service.poll(sub.id).unwrap().unwrap();
    assert_eq!(next.id, 2);
}

#[test]
fn gap_reports_paused_and_resume_continues_at_original_watermark() {
    let mut service = service();
    let sub = service.subscribe(IDS_SQL, &[]).unwrap();
    assert_eq!(sub.watermark, 1);

    // A batch with a sequence jump creates a change gap at expected 2.
    let gap_batch = TransactionBatch::heartbeat(4, 4);
    let error = service
        .apply_subscription_batch(sub.id, &gap_batch)
        .unwrap_err();
    assert!(matches!(
        error,
        SubscriptionError::Gap {
            subscription: 1,
            expected: 2,
            observed: 4
        }
    ));
    assert_eq!(service.subscription_status(sub.id).unwrap(), SubscriptionStatus::Paused);
    let paused = service.subscription(sub.id).unwrap();
    assert!(paused.is_paused());
    assert_eq!(paused.gap, Some(cachedialect::subscription::GapInfo { expected: 2, observed: 4 }));
    // The original read watermark is unchanged while paused.
    assert_eq!(paused.watermark, 1);

    // Explicit resume after the feed has been filled: cursor stays at the
    // original watermark+1.
    let resumed = service.resume_subscription(sub.id).unwrap();
    assert!(resumed.is_active());
    assert_eq!(resumed.watermark, 1);

    // Replay the contiguous missing segment 2..=4. Heartbeats carry no row
    // changes and the query output is unchanged, so no notifications fire.
    for sequence in 2..=4u64 {
        let outcome = service
            .apply_subscription_batch(
                sub.id,
                &TransactionBatch::heartbeat(sequence, sequence),
            )
            .unwrap();
        assert!(!outcome.is_notification());
    }
    let current = service.subscription(sub.id).unwrap();
    assert_eq!(current.status, SubscriptionStatus::Active);
    assert_eq!(current.watermark, 4);
}

#[test]
fn reset_explicitly_rebases_and_preserves_identity() {
    let mut service = service();
    let sub = service.subscribe(RANGE_SQL, &[]).unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let pending = service.poll(sub.id).unwrap().unwrap();
    assert_eq!(pending.id, 1);
    // Deliberately do not ack: the notification is inflight.

    let reset = service.reset_subscription(sub.id).unwrap();
    assert_eq!(reset.id, sub.id);
    assert!(reset.is_active());
    assert_eq!(reset.rows, vec![id_name_row(1, "a"), id_name_row(2, "b")]);
    assert_eq!(reset.pending_count(), 0);
    assert!(service.poll_subscription(sub.id).unwrap().is_none());

    // New changes continue with monotonic notification ids on the same sub.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 17, "b", "y"))])
        .unwrap();
    let notification = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(notification.id, 2);
    assert_eq!(notification.rows, vec![id_name_row(1, "a")]);
}

#[test]
fn named_subscription_cannot_be_preempted_and_cursors_are_independent() {
    let mut service = service();
    let range = service
        .subscribe_named("range-18-30", RANGE_SQL, &[])
        .unwrap();
    let adults = service.subscribe(IDS_SQL, &[]).unwrap();
    assert_eq!(range.id, 1);
    assert_eq!(adults.id, 2);

    // A second registration with the same name (case-insensitive) is rejected
    // and cannot take over the original subscription's position.
    let error = service
        .subscribe_named("RANGE-18-30", IDS_SQL, &[])
        .unwrap_err();
    assert!(matches!(error, SubscriptionError::NameTaken { .. }));
    let owner = service.subscription_by_name("range-18-30").unwrap();
    assert_eq!(owner.id, 1);
    assert_eq!(owner.sql, RANGE_SQL);

    // seq 2: user 2 enters the narrow range; the broad age query output is
    // unchanged.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let range_event = service.poll(range.id).unwrap().unwrap();
    assert_eq!(range_event.id, 1);
    assert_eq!(range_event.rows.len(), 2);
    assert!(service.poll(adults.id).unwrap().is_none());
    // Fluent handle ack works as well.
    range.ack(&mut service, range_event.id).unwrap();

    // seq 3: user 2 leaves both result sets.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 17, "b", "y"))])
        .unwrap();
    let range_event2 = service.poll(&range).unwrap().unwrap();
    assert_eq!(range_event2.id, 2);
    assert_eq!(range_event2.rows, vec![id_name_row(1, "a")]);
    let adults_event = service.poll(adults.id).unwrap().unwrap();
    assert_eq!(adults_event.id, 1);
    assert_eq!(adults_event.rows, vec![id_row(1)]);

    // Each cursor advanced on its own; acking one never touches the other.
    assert_eq!(service.subscription(range.id).unwrap().watermark, 3);
    assert_eq!(service.subscription(adults.id).unwrap().watermark, 3);
    assert_eq!(service.subscription_count(), 2);

    // Unsubscribing releases the name; a fresh named registration gets a new id.
    service.unsubscribe(adults.id).unwrap();
    assert!(service.subscription(adults.id).is_err());
    let replacement = service
        .subscribe_named("adults", IDS_SQL, &[])
        .unwrap();
    assert_eq!(replacement.id, 3);
}

#[test]
fn reopen_preserves_subscription_and_notification_identity() {
    let dir = temp_dir("reopen");
    let path = dir.join("subscriptions.txt");

    let mut first = service();
    let sub = first.subscribe(RANGE_SQL, &[]).unwrap();
    first
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let notification = first.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(notification.id, 1);
    assert_eq!(notification.rows.len(), 2);
    // No ack: the notification is inflight when the state is persisted.
    first.save_subscriptions(&path).unwrap();

    // Reopen against a rebuilt database at the same committed state.
    let mut reopened = service();
    reopened
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let report = reopened.load_subscriptions(&path).unwrap();
    assert_eq!(report.subscriptions, 1);
    assert_eq!(report.notifications, 1);

    let restored = reopened.subscription(1).unwrap();
    assert_eq!(restored.id, sub.id);
    assert_eq!(restored.name, sub.name);
    assert_eq!(restored.sql, RANGE_SQL);
    assert_eq!(restored.watermark, 2);
    assert_eq!(restored.rows, notification.rows);
    assert_eq!(restored.unacked, 1);

    // Ack loss across reopen: same notification identity is redelivered.
    let redelivered = reopened.poll_subscription(1).unwrap().unwrap();
    assert_eq!(redelivered.id, notification.id);
    assert_eq!(redelivered.sequence, notification.sequence);
    assert_eq!(redelivered.transaction_id, notification.transaction_id);
    assert_eq!(redelivered.rows, notification.rows);
    reopened.acknowledge(1, &redelivered).unwrap();
    assert!(reopened.poll(1).unwrap().is_none());

    // The reopened subscription continues from its original position. The next
    // service transaction is sequence 3 and produces notification id 2.
    reopened
        .transact(vec![WriteOp::upsert("users", user(1, 17, "a", "x"))])
        .unwrap();
    let next = reopened.poll_subscription(1).unwrap().unwrap();
    assert_eq!(next.id, 2);
    assert_eq!(next.sequence, 3);
    assert_eq!(next.rows, vec![id_name_row(2, "b")]);

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn paused_subscription_is_persisted_and_resumes_after_reopen() {
    let dir = temp_dir("paused-reopen");
    let path = dir.join("subscriptions.txt");

    let mut first = service();
    let sub = first.subscribe(IDS_SQL, &[]).unwrap();
    let error = first
        .apply_subscription_batch(sub.id, &TransactionBatch::heartbeat(7, 7))
        .unwrap_err();
    assert!(matches!(error, SubscriptionError::Gap { .. }));
    first.save_subscriptions(&path).unwrap();

    let mut reopened = service();
    let report = reopened.load_subscriptions(&path).unwrap();
    assert_eq!(report.subscriptions, 1);
    let restored = reopened.subscription(1).unwrap();
    assert_eq!(restored.status, SubscriptionStatus::Paused);
    assert_eq!(
        restored.gap,
        Some(cachedialect::subscription::GapInfo { expected: 2, observed: 7 })
    );

    reopened.resume_subscription(1).unwrap();
    for sequence in 2..=7u64 {
        let outcome = reopened
            .apply_subscription_batch(1, &TransactionBatch::heartbeat(sequence, sequence))
            .unwrap();
        assert!(!outcome.is_notification());
    }
    assert_eq!(reopened.subscription(1).unwrap().watermark, 7);

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn registry_direct_api_drives_independent_subscriptions() {
    use cachedialect::subscription::SubscriptionRegistry;
    let mut registry = SubscriptionRegistry::new();
    assert!(registry.is_empty());
    let mut service = service();
    let first = registry
        .register_sql(RANGE_SQL, &[], service.database(), 1, None)
        .unwrap();
    assert_eq!(first.id, 1);
    assert_eq!(first.rows, vec![id_name_row(1, "a")]);

    // A real batch from the service can be offered to the registry directly.
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let batch = service.last_batch().unwrap().clone();
    let outcome = registry.apply_batch(1, &batch, service.database()).unwrap();
    let notification = outcome.notification().expect("notified");
    assert_eq!(notification.rows.len(), 2);
    assert_eq!(registry.poll(1).unwrap().unwrap().id, notification.id);
    registry.ack(1, notification.id).unwrap();
}

#[test]
fn alias_module_paths_and_free_functions_resolve() {
    let _notify: Option<cachedialect::notify::Subscription> = None;
    let _watch: Option<cachedialect::watch::Notification> = None;
    let _subscriber: Option<cachedialect::subscriber::Subscription> = None;
    let _plural: Option<cachedialect::subscriptions::SubscriptionRegistry> = None;
    let _engine_sub: Option<cachedialect::engine::Subscription> = None;
    let _engine_notif: Option<cachedialect::engine::Notification> = None;

    let mut service = service();
    // Free-function style.
    let sub = cachedialect::subscription::subscribe(&mut service, RANGE_SQL, &[]).unwrap();
    assert_eq!(sub.id, 1);
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let notification = cachedialect::subscription::poll(&mut service, sub.id)
        .unwrap()
        .unwrap();
    assert_eq!(notification.id, 1);
    cachedialect::subscription::acknowledge(&mut service, sub.id, notification.id).unwrap();
    assert!(cachedialect::subscription::poll(&mut service, sub.id)
        .unwrap()
        .is_none());

    // Owned-params call style is accepted too.
    let owned = service
        .subscribe(
            "select id from users where age >= $1",
            vec![Value::Int(18)],
        )
        .unwrap();
    assert_eq!(owned.rows.len(), 2);
}

#[test]
fn persistence_roundtrips_mixed_phases_and_special_values() {
    use cachedialect::subscription::SubscriptionRegistry;
    let dir = temp_dir("persist-mixed");
    let path = dir.join("subs-mixed.txt");

    let mut service = service();
    let sql = "select id,name,note from users where name = $1 order by id";
    let sub = service
        .subscribe(sql, &[Value::Text("a".into())])
        .unwrap();
    // Two changes for name='a' (user 1): note updates produce output changes
    // because `note` is projected by this query.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 20, "a", "note-1"))])
        .unwrap();
    service
        .transact(vec![WriteOp::upsert(
            "users",
            user(1, 20, "a", "héllo\ttab\nnewline \u{1f}"),
        )])
        .unwrap();
    // First notification claimed (inflight, unacked); second stays queued.
    let first = service.poll_subscription(sub.id).unwrap().unwrap();
    assert_eq!(first.id, 1);
    service.save_subscriptions(&path).unwrap();

    let mut restored = SubscriptionRegistry::new();
    let report = restored.load(&path).unwrap();
    assert_eq!(report.subscriptions, 1);
    assert_eq!(report.notifications, 2);

    // Inflight first: same identity and exact special-character payload.
    let redelivered = restored.poll(sub.id).unwrap().unwrap();
    assert_eq!(redelivered.id, first.id);
    assert_eq!(redelivered.rows, first.rows);
    restored.ack(sub.id, redelivered.id).unwrap();
    // Then the queued second notification with its stable id.
    let second = restored.poll(sub.id).unwrap().unwrap();
    assert_eq!(second.id, 2);
    let note = second.rows[0].get("note").unwrap();
    assert_eq!(
        note,
        &Value::Text("héllo\ttab\nnewline \u{1f}".into())
    );
    // The restored snapshot carries the baseline and events.
    let snapshot = restored.get(sub.id).unwrap();
    assert_eq!(snapshot.params, vec![Value::Text("a".into())]);
    assert_eq!(snapshot.watermark, 3);

    fs::remove_dir_all(&dir).unwrap();
}
