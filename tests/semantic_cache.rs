use cachedialect::cache::{
    load_cache_file, save_cache_file, write_v1_sample, CacheStore, FaultPoint,
};
use cachedialect::changefeed::ConsumerFault;
use cachedialect::dialect::{parse_query, Value};
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::oracle::{compare_query, run_workload};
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
    let v2 = dir.join("cache.v3");
    save_cache_file(&v2, service.cache()).unwrap();
    let mut loaded = CacheStore::new();
    let report = load_cache_file(&v2, &mut loaded).unwrap();
    assert_eq!(report.format_version, 3);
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
