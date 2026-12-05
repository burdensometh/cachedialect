use cachedialect::cache::{
    load_cache_file, save_cache_file, write_v1_sample, CacheStore, FaultPoint,
};
use cachedialect::changefeed::ConsumerFault;
use cachedialect::dialect::{fingerprint, parse_query, Value};
use cachedialect::engine::{
    CacheDialect, CacheMode, Column, ColumnType, Row, ServiceError, WriteOp,
};
use cachedialect::oracle::{compare_query, run_workload};
use std::collections::{BTreeMap, BTreeSet};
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
fn integer_condition_spellings_share_one_entry() {
    let mut service = service();
    let first = service
        .query(
            "select id,name from users where age >= $1 order by id",
            &[Value::Int(18)],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!first.cache_hit);
    let entry_id = first.published.as_ref().unwrap().entry_id;

    // The same integer condition spelled as narrowable text, as an explicit
    // cast, as a bound text parameter, and as an integer literal all reuse
    // the published entry.
    for (sql, params) in [
        (
            "select id,name from users where age >= '18' order by id",
            &[][..],
        ),
        (
            "select id,name from users where age >= cast('18' as int) order by id",
            &[][..],
        ),
        (
            "select id,name from users where age >= $1 order by id",
            &[Value::Text("18".into())][..],
        ),
        (
            "select id,name from users where age >= cast($1 as int) order by id",
            &[Value::Text("18".into())][..],
        ),
        (
            "select id,name from users where age >= 18 order by id",
            &[][..],
        ),
    ] {
        let outcome = service.query(sql, params, CacheMode::Use).unwrap();
        assert!(outcome.cache_hit, "expected hit for {sql}");
        assert_eq!(outcome.cache_entry_id, Some(entry_id));
        assert_eq!(outcome.rows, first.rows);
    }

    // BETWEEN and IN canonicalize per value as well.
    let between_int = service
        .query(
            "select id from users where age between 18 and 30 order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!between_int.cache_hit);
    let between_text = service
        .query(
            "select id from users where age between '18' and '30' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(between_text.cache_hit);
    assert_eq!(between_int.rows, between_text.rows);

    let in_int = service
        .query(
            "select id from users where age in (18, 40) order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!in_int.cache_hit);
    let in_text = service
        .query(
            "select id from users where age in ('18', '40') order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(in_text.cache_hit);
    assert_eq!(in_int.rows, in_text.rows);
}

#[test]
fn unsafe_text_spellings_get_separate_entries() {
    let mut service = service();
    // Overflow and unparseable text cannot narrow to an integer: they match
    // nothing and publish their own entries, never the integer entry.
    let overflow = service
        .query(
            "select id from users where age >= '99999999999999999999' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!overflow.cache_hit);
    assert!(overflow.rows.is_empty());
    let junk = service
        .query(
            "select id from users where age >= 'eighteen' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!junk.cache_hit);
    assert!(junk.rows.is_empty());

    let int_form = service
        .query(
            "select id from users where age >= 18 order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!int_form.cache_hit);
    assert_eq!(int_form.rows.len(), 2);
    let text_form = service
        .query(
            "select id from users where age >= '18' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(text_form.cache_hit);
    assert_eq!(text_form.rows.len(), 2);

    // The unsafe spellings still resolve to their own retained entries.
    assert!(
        service
            .query(
                "select id from users where age >= '99999999999999999999' order by id",
                &[],
                CacheMode::Use,
            )
            .unwrap()
            .cache_hit
    );
    assert!(
        service
            .query(
                "select id from users where age >= 'eighteen' order by id",
                &[],
                CacheMode::Use,
            )
            .unwrap()
            .cache_hit
    );
}

#[test]
fn text_collation_conditions_stay_separate() {
    let mut service = service();
    // name is a TEXT column: the comparison follows text ordering and must
    // never alias the integer condition.
    let text_form = service
        .query(
            "select id from users where name >= '18' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!text_form.cache_hit);
    assert_eq!(text_form.rows.len(), 2);
    // An integer literal on a text column is a different condition with a
    // different (empty) result and its own entry.
    let int_form = service
        .query(
            "select id from users where name >= 18 order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!int_form.cache_hit);
    assert!(int_form.rows.is_empty());
    let again = service
        .query(
            "select id from users where name >= '18' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(again.cache_hit);
    assert_eq!(again.rows.len(), 2);
}

#[test]
fn failed_casts_are_binding_errors() {
    let mut service = service();
    let error = service
        .query(
            "select id from users where age >= cast('abc' as int)",
            &[],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(matches!(error, ServiceError::Binding(_)));
    let error = service
        .query(
            "select id from users where age >= cast('99999999999999999999' as int)",
            &[],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(matches!(error, ServiceError::Binding(_)));
    let error = service
        .query(
            "select id from users where age >= cast($1 as int)",
            &[Value::Text("nope".into())],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(matches!(error, ServiceError::Binding(_)));
}

#[test]
fn equivalent_spellings_advance_one_invalidation_generation() {
    let mut service = service();
    let first = service
        .query(
            "select id,name from users where age >= $1 and age <= $2 order by id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .unwrap();
    let entry_id = first.published.as_ref().unwrap().entry_id;
    for sql in [
        "select id,name from users where age >= '18' and age <= '30' order by id",
        "select id,name from users where age >= cast('18' as int) and age <= cast('30' as int) order by id",
    ] {
        assert!(service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
    }

    let invalidations_before = service.stats().invalidations;
    let outcome = service
        .transact(vec![WriteOp::upsert("users", user(2, 25, "b", "y"))])
        .unwrap();
    // One shared entry means the change stream retires exactly one entry at
    // exactly one generation for the whole equivalence class.
    assert_eq!(
        outcome.cache_report.invalidated_entries,
        BTreeSet::from([entry_id])
    );
    assert_eq!(service.stats().invalidations, invalidations_before + 1);

    let miss = service
        .query(
            "select id,name from users where age >= '18' and age <= '30' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!miss.cache_hit);
    assert_eq!(miss.rows.len(), 2);
    let hit = service
        .query(
            "select id,name from users where age >= $1 and age <= $2 order by id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .unwrap();
    assert!(hit.cache_hit);
    assert_eq!(hit.rows.len(), 2);
}

#[test]
fn old_fingerprint_records_never_hit_new_semantics() {
    let dir = temp_dir("restart");
    let sql = "select id from users where age >= 18";

    // A v3 snapshot round-trips but stays conservative after a restart.
    let mut original = service();
    original.query(sql, &[], CacheMode::Use).unwrap();
    let v3 = dir.join("cache.v3");
    save_cache_file(&v3, original.cache()).unwrap();
    let mut restarted = service();
    let report = load_cache_file(&v3, restarted.cache_mut()).unwrap();
    assert_eq!(report.format_version, 3);
    assert_eq!(report.imported_entries, 1);
    assert!(!restarted.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
    // The fresh publish then serves the equivalent text spelling.
    assert!(
        restarted
            .query(
                "select id from users where age >= '18'",
                &[],
                CacheMode::Use
            )
            .unwrap()
            .cache_hit
    );

    // A v2-era record of the *same* query carries fingerprint version 2 and
    // the old value-bearing canonical form, so it can never satisfy a
    // version-3 lookup.
    let query = parse_query(sql).unwrap();
    let current = fingerprint(&query);
    assert_eq!(current.version, 3);
    assert_eq!(
        current.canonical,
        "select:id|from:users|where:cmp:age:>=:?|order:|limit:-"
    );
    let v2 = dir.join("cache.v2");
    fs::write(
        &v2,
        format!(
            "cachedialect-cache-v2\nentry\t1\t0\t{}\t{}\t1\t1\t{}\nend\n",
            hex_str("select:id|from:users|where:cmp:age:>=:lit:i:18|order:|limit:-"),
            hex_str("age:>=:i:18"),
            hex_str("users")
        ),
    )
    .unwrap();
    let mut legacy = CacheStore::new();
    let report = load_cache_file(&v2, &mut legacy).unwrap();
    assert_eq!(report.format_version, 2);
    assert!(legacy
        .entries()
        .all(|entry| entry.key.fingerprint.version == 2));
    let mut restarted = service();
    load_cache_file(&v2, restarted.cache_mut()).unwrap();
    assert!(!restarted.query(sql, &[], CacheMode::Use).unwrap().cache_hit);
    fs::remove_dir_all(dir).unwrap();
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
    let v3 = dir.join("cache.v3");
    save_cache_file(&v3, service.cache()).unwrap();
    let mut loaded = CacheStore::new();
    let report = load_cache_file(&v3, &mut loaded).unwrap();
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

fn hex_str(value: &str) -> String {
    value.bytes().map(|b| format!("{b:02x}")).collect()
}

fn now() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}
