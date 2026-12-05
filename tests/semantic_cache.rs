use cachedialect::cache::{
    load_cache_file, save_cache_file, write_v1_sample, CacheStore, FaultPoint,
};
use cachedialect::changefeed::ConsumerFault;
use cachedialect::dialect::{parse_query, Value};
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::oracle::{
    audit_changes, compare_query, run_disjunctive_workload, run_workload, ObservedChange,
};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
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

#[test]
fn equivalent_parameterized_query_hits_same_entry() {
    let mut service = service();
    let first = service
        .query(
            "select id,name from users where age >= $1 and age <= $2 order by id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!first.cache_hit);
    let second = service
        .query(
            "SELECT id,name FROM users WHERE age <= $2 AND age >= $1 ORDER BY id ASC",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .unwrap();
    assert!(second.cache_hit);
    assert_eq!(first.rows, second.rows);
}

#[test]
fn unread_column_update_preserves_entry() {
    let mut service = service();
    let sql = "select id,name from users where age between 18 and 30 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(1, 20, "a", "new note"))])
        .unwrap();
    assert!(service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn row_entering_range_invalidates() {
    let mut service = service();
    let sql = "select id,name from users where age between 18 and 30 order by id";
    let before = service.query(sql, &[], CacheMode::Use).unwrap();
    assert_eq!(before.rows.len(), 1);
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let after = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(after.rows.len(), 2);
}

#[test]
fn fixed_reader_can_use_old_generation() {
    let mut service = service();
    let sql = "select id,name from users where age >= 18 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let old_view = service.begin_read();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 17, "b", "y"))])
        .unwrap();
    let old = service
        .query_at(sql, &[], CacheMode::Use, old_view)
        .unwrap();
    assert!(old.cache_hit);
    assert_eq!(old.rows.len(), 2);
    let current = service.query(sql, &[], CacheMode::Use).unwrap();
    assert_eq!(current.rows.len(), 1);
}

#[test]
fn late_query_result_is_not_published_into_new_generation() {
    let mut service = service();
    let old_view = service.begin_read();
    service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    let outcome = service
        .query_at(
            "select id from users where age between 18 and 30",
            &[],
            CacheMode::Use,
            old_view,
        )
        .unwrap();
    assert!(!outcome.cache_hit);
    assert!(outcome
        .publish_rejection
        .as_deref()
        .unwrap()
        .contains("cannot publish"));
}

#[test]
fn failed_batch_does_not_leave_partial_invalidation() {
    let mut service = service();
    let sql = "select id from users where age >= 18";
    service.query(sql, &[], CacheMode::Use).unwrap();
    service
        .consumer_mut()
        .set_fault(ConsumerFault::AfterFirstChange);
    let error = service
        .transact(vec![WriteOp::upsert("users", user(1, 21, "a", "x"))])
        .unwrap_err();
    assert!(error.to_string().contains("after-first-change"));
    assert!(!service.cache().feed_safe());
    assert!(service.query(sql, &[], CacheMode::RequireHit).is_err());
    service.reconcile_feed();
    assert!(!service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn cache_persistence_is_atomic_and_old_samples_are_conservative() {
    let mut service = service();
    service
        .query("select id from users where age >= 18", &[], CacheMode::Use)
        .unwrap();
    let dir = temp_dir("persist");
    let v2 = dir.join("cache.v2");
    save_cache_file(&v2, service.cache()).unwrap();
    let mut loaded = CacheStore::new();
    let report = load_cache_file(&v2, &mut loaded).unwrap();
    assert_eq!(report.format_version, 2);
    assert!(report.imported_entries >= 1);
    assert_eq!(loaded.stats().active_entries, 0);

    let v1 = dir.join("cache.v1");
    write_v1_sample(&v1, "users", "legacy-select", &[user(1, 20, "a", "x")]).unwrap();
    let mut legacy = CacheStore::new();
    let report = load_cache_file(&v1, &mut legacy).unwrap();
    assert_eq!(report.format_version, 1);
    assert_eq!(report.reusable_entries, 0);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn invalidation_fault_before_boundary_keeps_entry() {
    let mut service = service();
    let sql = "select id from users where age >= 18";
    service.query(sql, &[], CacheMode::Use).unwrap();
    service
        .cache_mut()
        .set_fault(FaultPoint::BeforeInvalidation);
    let error = service
        .transact(vec![WriteOp::upsert("users", user(1, 30, "a", "x"))])
        .unwrap_err();
    assert!(error.to_string().contains("before-invalidation"));
    assert!(!service.cache().feed_safe());
}

#[test]
fn parser_rejects_unbounded_surface_instead_of_guessing() {
    assert!(parse_query("update users set age=1").is_err());
    assert!(parse_query("select id from users where age like '2%'").is_err());
    assert!(parse_query("select id from users limit $1").is_err());
}

#[test]
fn cached_path_matches_independent_bypass_and_workload() {
    let mut service = service();
    let comparison = compare_query(
        &mut service,
        "select id,name from users where age >= $1 order by age",
        &[Value::Int(18)],
    )
    .unwrap();
    assert!(comparison.identical);
    let report = run_workload(300).unwrap();
    assert_eq!(report.mismatches, 0);
    assert!(report.queries > 100);
}

fn account_service() -> CacheDialect {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "accounts",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("region", ColumnType::Text, false),
                Column::new("balance", ColumnType::Int, false),
                Column::new("note", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service
        .transact(vec![
            WriteOp::upsert("accounts", account(1, "east", 0, "seed")),
            WriteOp::upsert("accounts", account(2, "west", 15, "seed")),
            WriteOp::upsert("accounts", account(3, "west", 0, "seed")),
        ])
        .unwrap();
    service
}

fn account(id: i64, region: &str, balance: i64, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Int(balance)),
        ("note".into(), Value::Text(note.into())),
    ])
}

const DISJUNCTIVE: &str =
    "select id from accounts where region = 'east' or balance between 10 and 20 order by id";

#[test]
fn disjunctive_cache_invalidates_on_entry_leave_and_branch_move() {
    let mut service = account_service();
    let initial = service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    // Rows 1 (east) and 2 (balance 15) match; row 3 matches neither.
    assert_eq!(initial.rows.len(), 2);
    assert!(!initial.cache_hit);

    // Row 3 enters the balance branch (neither branch before).
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account(3, "west", 12, "enter"),
        )])
        .unwrap();
    let after_entry = service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    assert!(!after_entry.cache_hit);
    assert_eq!(after_entry.rows.len(), 3);

    // Re-cache the new result.
    service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();

    // Row 1 leaves the region branch into the outside region.
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account(1, "west", 0, "leave"),
        )])
        .unwrap();
    let after_leave = service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    assert!(!after_leave.cache_hit);

    // Re-cache, then move row 1 from the region branch to the balance branch.
    service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account(1, "west", 18, "move"),
        )])
        .unwrap();
    let after_move = service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    assert!(!after_move.cache_hit);
    // The row still satisfies the predicate overall, but its branch changed,
    // so the cached result had to be rebuilt.
    assert!(after_move
        .rows
        .iter()
        .any(|row| row.get("id") == Some(&Value::Int(1))));
}

#[test]
fn disjunctive_change_outside_both_branches_preserves_entry() {
    let mut service = account_service();
    service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    let before = service.stats();

    // Row 3 is west with balance 0: stays outside both branches on update.
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account(3, "west", 5, "still outside"),
        )])
        .unwrap();
    let after = service.stats();
    assert_eq!(after.filtered_candidates, before.filtered_candidates + 1);
    assert_eq!(after.examined_candidates, before.examined_candidates);
    assert_eq!(after.invalidations, before.invalidations);

    let outcome = service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();
    assert!(outcome.cache_hit);
    assert_eq!(outcome.rows.len(), 2);
}

#[test]
fn topk_frontier_entries_are_not_interval_pruned() {
    let mut service = account_service();
    let sql =
        "select id from accounts where region = 'east' or balance between 10 and 20 order by id limit 2";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let before = service.stats();

    // Row 3 stays outside the predicate, but a LIMIT/ORDER BY frontier means
    // the optimizer must not prune it: a future row could cross the frontier.
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account(3, "west", 5, "outside but frontier-guarded"),
        )])
        .unwrap();
    let after = service.stats();
    assert_eq!(after.filtered_candidates, before.filtered_candidates);
    assert!(after.examined_candidates > before.examined_candidates);
}

#[test]
fn differential_oracle_agrees_with_full_predicate_per_decision() {
    let mut service = account_service();
    service.query(DISJUNCTIVE, &[], CacheMode::Use).unwrap();

    let outside = account(3, "west", 0, "before");
    let entering = account(3, "west", 15, "after");
    let changed = BTreeSet::from(["balance".to_string()]);
    let changes = vec![ObservedChange {
        table: "accounts",
        old: Some(&outside),
        new: Some(&entering),
        changed_columns: &changed,
    }];
    let report = audit_changes(service.cache(), &changes);
    assert!(report.sound());
    // The change enters a branch, so it is not filtered and is audited.
    assert!(report.decisions_checked >= 1);
    assert_eq!(report.prune_soundness_violations, 0);

    // A genuinely outside-to-outside change must be filtered, and the
    // independent full-predicate evaluation must confirm both images reject.
    let far_old = account(3, "west", 0, "far");
    let far_new = account(3, "west", 5, "farther");
    let changes = vec![ObservedChange {
        table: "accounts",
        old: Some(&far_old),
        new: Some(&far_new),
        changed_columns: &changed,
    }];
    let report = audit_changes(service.cache(), &changes);
    assert!(report.sound());
    assert!(report.decisions_filtered >= 1);
}

#[test]
fn randomized_disjunctive_workload_stays_sound_and_matches_bypass() {
    let report = run_disjunctive_workload(500).unwrap();
    assert_eq!(report.result_mismatches, 0);
    assert!(report.queries > 0);
    assert!(report.writes > 0);
    assert!(report.differential.sound());
    // The workload deliberately moves rows across branch boundaries, so the
    // optimization must demonstrably have filtered some decisions.
    assert!(report.differential.decisions_filtered > 0);
}

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "cachedialect-{label}-{}-{}",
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
