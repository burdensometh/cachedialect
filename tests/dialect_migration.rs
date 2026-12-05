use cachedialect::cache::{
    load_cache_file, save_cache_file, CacheStore, DialectPhase, FaultPoint, MigrationCompletion,
};
use cachedialect::dialect::{fingerprint, fingerprint_for, parse_query, Dialect, Tri, Value};
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::oracle::audit_cache;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;

fn nullable_service(dialect: Dialect) -> CacheDialect {
    let mut service = CacheDialect::with_dialect(dialect);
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
            WriteOp::upsert("users", user(1, 20, "a", Some("x"))),
            WriteOp::upsert("users", user(2, 40, "b", None)),
            WriteOp::upsert("users", user(3, 50, "c", Some("z"))),
        ])
        .unwrap();
    service
}

fn user(id: i64, age: i64, name: &str, note: Option<&str>) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        (
            "note".into(),
            note.map(|v| Value::Text(v.into())).unwrap_or(Value::Null),
        ),
    ])
}

fn ids(rows: &[Row]) -> Vec<i64> {
    rows.iter()
        .map(|row| match row.get("id") {
            Some(Value::Int(id)) => *id,
            other => panic!("unexpected id value {other:?}"),
        })
        .collect()
}

#[test]
fn null_comparisons_use_explicit_three_valued_logic() {
    let mut service = nullable_service(Dialect::V3);
    // `=` against a value never matches a NULL column: the comparison is
    // UNKNOWN, and UNKNOWN rows stay out of the result.
    let eq = service
        .query(
            "select id from users where note = 'x' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(ids(&eq.rows), vec![1]);
    // `!=` also excludes NULL rows instead of treating the comparison as a
    // plain false/true toggle.
    let ne = service
        .query(
            "select id from users where note != 'x' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(ids(&ne.rows), vec![3]);
    // IS DISTINCT FROM is the NULL-safe inequality: NULL rows are distinct
    // from any value and therefore match.
    let distinct = service
        .query(
            "select id from users where note is distinct from 'x' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(ids(&distinct.rows), vec![2, 3]);
    let not_distinct = service
        .query(
            "select id from users where note is not distinct from 'x' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(ids(&not_distinct.rows), vec![1]);
    // Parameters flow through IS DISTINCT FROM like any other bound value.
    let param = service
        .query(
            "select id from users where note is distinct from $1 order by id",
            &[Value::Text("x".into())],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(ids(&param.rows), vec![2, 3]);
    let param_again = service
        .query(
            "select id from users where note is distinct from $1 order by id",
            &[Value::Text("x".into())],
            CacheMode::Use,
        )
        .unwrap();
    assert!(param_again.cache_hit);

    // The three-valued outcome is explicit at the expression layer.
    let query = parse_query("select id from users where note = null").unwrap();
    let tri = query
        .predicate
        .evaluate_tri(|_| Some(Value::Int(7)), &[])
        .unwrap();
    assert_eq!(tri, Tri::Unknown);
    let query = parse_query("select id from users where note is distinct from 'x'").unwrap();
    let tri = query
        .predicate
        .evaluate_tri(|_| Some(Value::Null), &[])
        .unwrap();
    assert_eq!(tri, Tri::True);
    let query = parse_query("select id from users where note is distinct from null").unwrap();
    let tri = query
        .predicate
        .evaluate_tri(|_| Some(Value::Null), &[])
        .unwrap();
    assert_eq!(tri, Tri::False);
}

#[test]
fn synonymous_null_predicates_share_a_cache_entry() {
    let mut service = nullable_service(Dialect::V3);
    let first = service
        .query("select id from users where note is null", &[], CacheMode::Use)
        .unwrap();
    assert!(!first.cache_hit);
    let second = service
        .query(
            "select id from users where note is not distinct from null",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(second.cache_hit);
    assert_eq!(first.rows, second.rows);

    let third = service
        .query(
            "select id from users where note is not null",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!third.cache_hit);
    let fourth = service
        .query(
            "select id from users where note is distinct from null",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(fourth.cache_hit);
    assert_eq!(third.rows, fourth.rows);

    // The merge happens at the fingerprint layer too.
    let is_null = parse_query("select id from users where note is null").unwrap();
    let not_distinct_null =
        parse_query("select id from users where note is not distinct from null").unwrap();
    assert_eq!(fingerprint(&is_null), fingerprint(&not_distinct_null));
    let is_not_null = parse_query("select id from users where note is not null").unwrap();
    let distinct_null =
        parse_query("select id from users where note is distinct from null").unwrap();
    assert_eq!(fingerprint(&is_not_null), fingerprint(&distinct_null));
}

#[test]
fn fingerprints_never_mix_two_and_three_valued_readings() {
    let query = parse_query("select id from users where age >= 18").unwrap();
    let v2 = fingerprint_for(Dialect::V2, &query);
    let v3 = fingerprint_for(Dialect::V3, &query);
    assert_eq!(v2.version, 2);
    assert_eq!(v3.version, 3);
    // The canonical text is shared, but the version salts the hash so the two
    // interpretations can never collide in one cache key.
    assert_eq!(v2.canonical, v3.canonical);
    assert_ne!(v2.hash, v3.hash);
    assert_ne!(v2, v3);
}

#[test]
fn migration_reads_v2_and_v3_records_side_by_side() {
    let mut service = nullable_service(Dialect::V2);
    let sql = "select id,name from users where age >= 18 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let legacy_view = service.begin_read();
    service.begin_dialect_migration().unwrap();
    assert!(matches!(
        service.dialect_phase(),
        DialectPhase::Migrating(_)
    ));

    // The old view still hits the v2 entry with its original semantics.
    let old = service
        .query_at(sql, &[], CacheMode::Use, legacy_view)
        .unwrap();
    assert!(old.cache_hit);
    assert_eq!(old.rows.len(), 3);

    // New reads are v3: they miss the v2 entry and publish their own.
    let fresh = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!fresh.cache_hit);
    let fresh_again = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(fresh_again.cache_hit);
    assert_eq!(old.rows, fresh_again.rows);

    let audit = audit_cache(&service);
    assert!(audit
        .entries
        .iter()
        .any(|entry| entry.fingerprint_version == 2));
    assert!(audit
        .entries
        .iter()
        .any(|entry| entry.fingerprint_version == 3));
    service.end_read(legacy_view);
}

#[test]
fn one_change_invalidates_each_generation_by_its_own_semantics() {
    let mut service = nullable_service(Dialect::V2);
    service
        .query("select id from users where age >= 18", &[], CacheMode::Use)
        .unwrap();
    service.begin_dialect_migration().unwrap();
    service
        .query(
            "select id from users where note is distinct from 'x'",
            &[],
            CacheMode::Use,
        )
        .unwrap();

    // Update only `note` on user 1: unread by the v2 entry, but the row
    // enters the v3 IS DISTINCT FROM result.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 20, "a", Some("y")))])
        .unwrap();
    let audit = audit_cache(&service);
    let v2_entry = audit
        .entries
        .iter()
        .find(|entry| entry.fingerprint_version == 2)
        .expect("v2 entry");
    let v3_entry = audit
        .entries
        .iter()
        .find(|entry| entry.fingerprint_version == 3)
        .expect("v3 entry");
    assert_eq!(v2_entry.invalidated_generation, None);
    assert!(v3_entry.invalidated_generation.is_some());

    // The v3 query re-executes and now includes the changed row.
    let outcome = service
        .query(
            "select id from users where note is distinct from 'x' order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(!outcome.cache_hit);
    assert_eq!(ids(&outcome.rows), vec![1, 2, 3]);
}

#[test]
fn v2_views_keep_publishing_during_migration_and_extend_the_backfill() {
    let mut service = nullable_service(Dialect::V2);
    service
        .query("select id from users where age >= 18", &[], CacheMode::Use)
        .unwrap();
    let legacy_view = service.begin_read();
    service.begin_dialect_migration().unwrap();

    // A v2 view misses a new query and publishes a fresh v2 entry while the
    // migration is already running.
    let outcome = service
        .query_at(
            "select id from users where age >= 40",
            &[],
            CacheMode::Use,
            legacy_view,
        )
        .unwrap();
    assert!(!outcome.cache_hit);
    assert!(outcome.published.is_some());

    // The backfill backlog includes entries published after the migration
    // began, and completion accounts for them.
    let report = service.backfill_dialect(usize::MAX).unwrap();
    assert_eq!(report.remaining, 0);
    let audit = audit_cache(&service);
    assert_eq!(
        audit
            .entries
            .iter()
            .filter(|entry| entry.fingerprint_version == 2)
            .count(),
        2
    );
    assert_eq!(
        audit
            .entries
            .iter()
            .filter(|entry| entry.fingerprint_version == 3)
            .count(),
        2
    );
    service.end_read(legacy_view);
    assert!(matches!(
        service.complete_dialect_migration().unwrap(),
        MigrationCompletion::Completed {
            dropped_legacy_entries: 2
        }
    ));
}

#[test]
fn completion_waits_for_backfill_and_legacy_views() {
    let mut service = nullable_service(Dialect::V2);
    let sql = "select id,name from users where age >= 18 order by id";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let legacy_view = service.begin_read();
    service.begin_dialect_migration().unwrap();

    // Backfill must finish before the v2 generation can go away.
    let deferred = service.complete_dialect_migration().unwrap();
    assert!(matches!(
        deferred,
        MigrationCompletion::Deferred {
            backfill_remaining,
            ..
        } if backfill_remaining > 0
    ));

    let report = service.backfill_dialect(usize::MAX).unwrap();
    assert_eq!(report.remaining, 0);

    // An open legacy view still pins the v2 generation.
    let deferred = service.complete_dialect_migration().unwrap();
    assert!(matches!(
        deferred,
        MigrationCompletion::Deferred {
            backfill_remaining: 0,
            oldest_legacy_view: Some(_),
        }
    ));

    service.end_read(legacy_view);
    let completed = service.complete_dialect_migration().unwrap();
    assert!(matches!(
        completed,
        MigrationCompletion::Completed {
            dropped_legacy_entries,
        } if dropped_legacy_entries >= 1
    ));
    assert!(matches!(
        service.dialect_phase(),
        DialectPhase::Stable { version: 3 }
    ));

    // Only v3 entries remain, and the backfilled twin serves the query.
    let audit = audit_cache(&service);
    assert!(!audit.entries.is_empty());
    assert!(audit
        .entries
        .iter()
        .all(|entry| entry.fingerprint_version == 3));
    let outcome = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(outcome.cache_hit);
    assert_eq!(outcome.rows.len(), 3);
}

#[test]
fn failed_backfill_never_leaves_a_half_migrated_key() {
    let mut service = nullable_service(Dialect::V2);
    service
        .query("select id from users where age >= 18", &[], CacheMode::Use)
        .unwrap();
    service
        .query("select id from users where age >= 40", &[], CacheMode::Use)
        .unwrap();
    service.begin_dialect_migration().unwrap();

    // Migrate one key, then fail the next pass partway through the backlog.
    let first = service.backfill_dialect(1).unwrap();
    assert_eq!(first.migrated, 1);
    assert!(first.remaining > 0);
    service.cache_mut().set_fault(FaultPoint::DuringBackfill);
    let error = service.backfill_dialect(usize::MAX).unwrap_err();
    assert!(error.to_string().contains("during-backfill"));

    // Every installed v3 twin is complete and still has its v2 sibling: no
    // key is half-migrated.
    let store = service.cache();
    let v2_keys = store
        .entries()
        .filter(|entry| entry.key.fingerprint.version == 2)
        .map(|entry| {
            (
                entry.key.fingerprint.canonical.as_str(),
                entry.key.bound.as_str(),
            )
        })
        .collect::<BTreeSet<_>>();
    assert!(!v2_keys.is_empty());
    for twin in store
        .entries()
        .filter(|entry| entry.key.fingerprint.version == 3)
    {
        assert!(v2_keys.contains(&(
            twin.key.fingerprint.canonical.as_str(),
            twin.key.bound.as_str()
        )));
        assert_eq!(twin.evidence.version, 3);
    }

    // Recovery re-runs the backfill idempotently and converges.
    service.cache_mut().set_fault(FaultPoint::None);
    let report = service.backfill_dialect(usize::MAX).unwrap();
    assert_eq!(report.remaining, 0);
    let again = service.backfill_dialect(usize::MAX).unwrap();
    assert_eq!(again.migrated, 0);
    assert!(matches!(
        service.complete_dialect_migration().unwrap(),
        MigrationCompletion::Completed { .. }
    ));
}

#[test]
fn gc_keeps_v2_generations_pinned_by_legacy_views() {
    let mut service = nullable_service(Dialect::V2);
    let sql = "select id from users where age >= 18";
    service.query(sql, &[], CacheMode::Use).unwrap();
    let legacy_view = service.begin_read();
    // User 1 leaves the result at generation 2, invalidating the entry.
    service
        .transact(vec![WriteOp::upsert("users", user(1, 10, "a", Some("x")))])
        .unwrap();
    service.begin_dialect_migration().unwrap();
    service.backfill_dialect(usize::MAX).unwrap();

    // The collector's horizon moves past the invalidation, but the legacy
    // view at generation 1 still pins the v2 record; its v3 twin (visible to
    // no legacy view) is collected.
    let removed = service.cache_mut().clear_retired_before(3);
    assert_eq!(removed, 1);
    let store = service.cache();
    assert!(store
        .entries()
        .any(|entry| entry.key.fingerprint.version == 2));
    assert!(store
        .entries()
        .all(|entry| entry.key.fingerprint.version != 3));

    // Once the view is released, completion drops the legacy generation.
    service.end_read(legacy_view);
    assert!(matches!(
        service.complete_dialect_migration().unwrap(),
        MigrationCompletion::Completed { .. }
    ));
}

#[test]
fn v2_views_reject_distinct_values_but_serve_null_synonyms() {
    let mut service = nullable_service(Dialect::V2);
    let error = service
        .query(
            "select id from users where note is distinct from 'x'",
            &[],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(error.to_string().contains("dialect v3"));

    // `IS DISTINCT FROM NULL` canonicalizes to `IS NOT NULL`, which the old
    // dialect evaluates identically, so a v2 view may serve it.
    let outcome = service
        .query(
            "select id from users where note is distinct from null order by id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(ids(&outcome.rows), vec![1, 3]);
}

#[test]
fn persisted_entries_keep_their_fingerprint_version() {
    let mut service = nullable_service(Dialect::V2);
    service
        .query("select id from users where age >= 18", &[], CacheMode::Use)
        .unwrap();
    service.begin_dialect_migration().unwrap();
    service
        .query("select id from users where age >= 40", &[], CacheMode::Use)
        .unwrap();

    let dir = temp_dir("dialect-persist");
    let path = dir.join("cache.v3");
    save_cache_file(&path, service.cache()).unwrap();
    let mut loaded = CacheStore::new();
    let report = load_cache_file(&path, &mut loaded).unwrap();
    assert_eq!(report.format_version, 3);
    let versions = loaded
        .entries()
        .map(|entry| entry.key.fingerprint.version)
        .collect::<BTreeSet<_>>();
    assert_eq!(versions, BTreeSet::from([2, 3]));
    // Imported records stay conservatively ineligible for reuse.
    assert_eq!(report.reusable_entries, 0);
    assert_eq!(loaded.stats().active_entries, 0);
    fs::remove_dir_all(dir).unwrap();
}

fn temp_dir(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "cachedialect-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&path).unwrap();
    path
}
