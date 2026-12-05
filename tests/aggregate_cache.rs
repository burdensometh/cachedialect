use cachedialect::changefeed::ConsumerFault;
use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::oracle::{audit_cache, compare_query};
use std::collections::BTreeMap;

const SQL: &str = "select region, count(*), sum(balance) from accounts group by region";

fn service() -> CacheDialect {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "accounts",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("region", ColumnType::Text, false),
                Column::new("balance", ColumnType::Int, true),
                Column::new("note", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service
        .transact(vec![
            WriteOp::upsert("accounts", account(1, "east", 100)),
            WriteOp::upsert("accounts", account(2, "east", 50)),
            WriteOp::upsert("accounts", account(3, "west", 70)),
        ])
        .unwrap();
    service
}

fn account(id: i64, region: &str, balance: i64) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Int(balance)),
    ])
}

fn account_null_balance(id: i64, region: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Null),
    ])
}

fn account_with_note(id: i64, region: &str, balance: i64, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Int(balance)),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn agg_row(region: &str, count: i64, sum: Value) -> Row {
    BTreeMap::from([
        ("region".into(), Value::Text(region.into())),
        ("count".into(), Value::Int(count)),
        ("sum_balance".into(), sum),
    ])
}

fn int(value: i64) -> Value {
    Value::Int(value)
}

#[test]
fn aggregate_result_caches_and_hits() {
    let mut service = service();
    let first = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(!first.cache_hit);
    assert_eq!(
        first.rows,
        vec![agg_row("east", 2, int(150)), agg_row("west", 1, int(70))]
    );
    let second = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(second.cache_hit);
    assert_eq!(first.rows, second.rows);
}

#[test]
fn insert_invalidates_only_its_own_group() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    let invalidations_before = service.stats().invalidations;
    service
        .transact(vec![WriteOp::upsert("accounts", account(4, "east", 25))])
        .unwrap();
    assert_eq!(service.stats().invalidations, invalidations_before + 1);
    let audit = audit_cache(&service);
    let retired = audit
        .entries
        .iter()
        .filter(|entry| entry.invalidated_generation.is_some())
        .count();
    assert_eq!(retired, 1, "only the east group entry may be retired");
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(!outcome.cache_hit);
    assert_eq!(
        outcome.rows,
        vec![agg_row("east", 3, int(175)), agg_row("west", 1, int(70))]
    );
    assert!(service.query(SQL, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn cross_group_update_invalidates_old_and_new_groups() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    let invalidations_before = service.stats().invalidations;
    service
        .transact(vec![WriteOp::upsert("accounts", account(3, "east", 70))])
        .unwrap();
    assert_eq!(
        service.stats().invalidations,
        invalidations_before + 2,
        "a row moving groups retires the old and the new group"
    );
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(!outcome.cache_hit);
    assert_eq!(
        outcome.rows,
        vec![agg_row("east", 3, int(220))],
        "the west group lost its last row and disappears"
    );
    assert!(service.query(SQL, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn unread_column_update_preserves_aggregate() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    let invalidations_before = service.stats().invalidations;
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account_with_note(1, "east", 100, "unrelated"),
        )])
        .unwrap();
    assert_eq!(service.stats().invalidations, invalidations_before);
    assert!(service.query(SQL, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn null_balance_is_counted_but_not_summed() {
    let mut service = service();
    service
        .transact(vec![
            WriteOp::upsert("accounts", account_null_balance(4, "east")),
            WriteOp::upsert("accounts", account_null_balance(5, "north")),
        ])
        .unwrap();
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert_eq!(
        outcome.rows,
        vec![
            agg_row("east", 3, int(150)),
            agg_row("north", 1, Value::Null),
            agg_row("west", 1, int(70)),
        ],
        "NULL amounts count toward COUNT but not toward SUM; an all-NULL group sums to NULL"
    );
}

#[test]
fn delete_updates_groups_and_empty_group_disappears() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::delete("accounts", Value::Int(3))])
        .unwrap();
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert_eq!(
        outcome.rows,
        vec![agg_row("east", 2, int(150))],
        "west lost its only row"
    );
    service
        .transact(vec![WriteOp::delete("accounts", Value::Int(2))])
        .unwrap();
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert_eq!(outcome.rows, vec![agg_row("east", 1, int(100))]);
}

#[test]
fn new_group_is_discovered_after_insert() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::upsert("accounts", account(4, "north", 30))])
        .unwrap();
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(!outcome.cache_hit);
    assert_eq!(
        outcome.rows,
        vec![
            agg_row("east", 2, int(150)),
            agg_row("north", 1, int(30)),
            agg_row("west", 1, int(70)),
        ]
    );
    assert!(service.query(SQL, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn pinned_view_keeps_original_and_new_reader_does_not_mix_generations() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    let pinned = service.begin_read();
    service
        .transact(vec![WriteOp::upsert("accounts", account(2, "east", 80))])
        .unwrap();
    let old = service.query_at(SQL, &[], CacheMode::Use, pinned).unwrap();
    assert!(old.cache_hit);
    assert_eq!(
        old.rows,
        vec![agg_row("east", 2, int(150)), agg_row("west", 1, int(70))],
        "the pinned view keeps the original aggregates"
    );
    let current = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert_eq!(
        current.rows,
        vec![agg_row("east", 2, int(180)), agg_row("west", 1, int(70))],
        "the new reader sees the new east aggregate, not a stale mix"
    );
    let still_pinned = service.query_at(SQL, &[], CacheMode::Use, pinned).unwrap();
    assert_eq!(still_pinned.rows, old.rows);
}

#[test]
fn predicate_filters_group_membership() {
    let mut service = service();
    let sql =
        "select region, count(*), sum(balance) from accounts where balance >= $1 group by region";
    let params = [Value::Int(60)];
    let first = service.query(sql, &params, CacheMode::Use).unwrap();
    assert_eq!(
        first.rows,
        vec![agg_row("east", 1, int(100)), agg_row("west", 1, int(70))]
    );
    let invalidations_before = service.stats().invalidations;
    service
        .transact(vec![WriteOp::upsert("accounts", account(4, "east", 10))])
        .unwrap();
    assert_eq!(
        service.stats().invalidations,
        invalidations_before,
        "a row outside the predicate touches no group"
    );
    assert!(
        service
            .query(sql, &params, CacheMode::Use)
            .unwrap()
            .cache_hit
    );
    service
        .transact(vec![WriteOp::upsert("accounts", account(5, "east", 200))])
        .unwrap();
    let outcome = service.query(sql, &params, CacheMode::Use).unwrap();
    assert_eq!(
        outcome.rows,
        vec![agg_row("east", 2, int(300)), agg_row("west", 1, int(70))]
    );
}

#[test]
fn global_aggregate_without_group_by() {
    let mut service = service();
    let sql = "select count(*), sum(balance) from accounts";
    let first = service.query(sql, &[], CacheMode::Use).unwrap();
    assert_eq!(
        first.rows,
        vec![BTreeMap::from([
            ("count".into(), Value::Int(3)),
            ("sum_balance".into(), Value::Int(220)),
        ])]
    );
    service
        .transact(vec![WriteOp::upsert("accounts", account(4, "west", 30))])
        .unwrap();
    let outcome = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!outcome.cache_hit);
    assert_eq!(
        outcome.rows,
        vec![BTreeMap::from([
            ("count".into(), Value::Int(4)),
            ("sum_balance".into(), Value::Int(250)),
        ])]
    );
}

#[test]
fn aggregate_cache_matches_bypass_oracle() {
    let mut service = service();
    service
        .transact(vec![
            WriteOp::upsert("accounts", account_null_balance(4, "east")),
            WriteOp::upsert("accounts", account(3, "east", 70)),
        ])
        .unwrap();
    service
        .transact(vec![WriteOp::delete("accounts", Value::Int(2))])
        .unwrap();
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account_with_note(1, "east", 100, "note only"),
        )])
        .unwrap();
    let comparison = compare_query(&mut service, SQL, &[]).unwrap();
    assert!(comparison.identical);
    let comparison = compare_query(&mut service, SQL, &[]).unwrap();
    assert!(comparison.identical);
    assert!(comparison.used_cache);
}

#[test]
fn require_hit_mode_applies_to_aggregates() {
    let mut service = service();
    assert!(service.query(SQL, &[], CacheMode::RequireHit).is_err());
    service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(
        service
            .query(SQL, &[], CacheMode::RequireHit)
            .unwrap()
            .cache_hit
    );
}

#[test]
fn feed_gap_and_reconcile_restart_aggregate_caching() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    service
        .consumer_mut()
        .set_fault(ConsumerFault::AfterFirstChange);
    assert!(service
        .transact(vec![WriteOp::upsert("accounts", account(4, "east", 25))])
        .is_err());
    assert!(!service.cache().feed_safe());
    let uncached = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(!uncached.cache_hit);
    assert_eq!(
        uncached.rows,
        vec![agg_row("east", 2, int(150)), agg_row("west", 1, int(70))],
        "during the feed gap, reads pin to the last consistent generation"
    );
    service.reconcile_feed();
    let republished = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(!republished.cache_hit);
    assert_eq!(
        republished.rows,
        vec![agg_row("east", 3, int(175)), agg_row("west", 1, int(70))]
    );
    assert!(service.query(SQL, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn aggregate_validation_rejects_unsupported_surface() {
    let mut service = service();
    let cases = [
        "select region, count(*) from accounts",
        "select count(*), sum(note) from accounts group by region",
        "select region, count(*) from accounts group by region order by region",
        "select region, count(*) from accounts group by region limit 2",
        "select region, count(*) from accounts group by missing",
        "select region, count(*) from accounts group by region having count(*) > 1",
    ];
    for sql in cases {
        assert!(service.query(sql, &[], CacheMode::Use).is_err(), "{sql}");
    }
}

#[test]
fn empty_result_is_cached_and_groups_reappear() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![
            WriteOp::delete("accounts", Value::Int(1)),
            WriteOp::delete("accounts", Value::Int(2)),
            WriteOp::delete("accounts", Value::Int(3)),
        ])
        .unwrap();
    let empty = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(empty.rows.is_empty());
    let cached_empty = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert!(cached_empty.cache_hit);
    assert!(cached_empty.rows.is_empty());
    service
        .transact(vec![WriteOp::upsert("accounts", account(9, "west", 5))])
        .unwrap();
    let outcome = service.query(SQL, &[], CacheMode::Use).unwrap();
    assert_eq!(outcome.rows, vec![agg_row("west", 1, int(5))]);
}

#[test]
fn count_column_skips_nulls() {
    let mut service = service();
    service
        .transact(vec![WriteOp::upsert(
            "accounts",
            account_null_balance(4, "east"),
        )])
        .unwrap();
    let outcome = service
        .query(
            "select region, count(balance) from accounts group by region",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert_eq!(
        outcome.rows,
        vec![
            BTreeMap::from([
                ("region".into(), Value::Text("east".into())),
                ("count_balance".into(), Value::Int(2)),
            ]),
            BTreeMap::from([
                ("region".into(), Value::Text("west".into())),
                ("count_balance".into(), Value::Int(1)),
            ]),
        ]
    );
}

#[test]
fn equivalent_aggregate_query_hits_same_groups() {
    let mut service = service();
    let params = [Value::Int(60), Value::Text("nowhere".into())];
    let first = service
        .query(
            "select region, count(*), sum(balance) from accounts where balance >= $1 and region != $2 group by region",
            &params,
            CacheMode::Use,
        )
        .unwrap();
    assert!(!first.cache_hit);
    let second = service
        .query(
            "SELECT region, COUNT(*), SUM(balance) FROM accounts WHERE region != $2 AND balance >= $1 GROUP BY region",
            &params,
            CacheMode::Use,
        )
        .unwrap();
    assert!(second.cache_hit);
    assert_eq!(first.rows, second.rows);
}

#[test]
fn late_aggregate_result_is_not_published_into_new_generation() {
    let mut service = service();
    let old_view = service.begin_read();
    service
        .transact(vec![WriteOp::upsert("accounts", account(4, "east", 25))])
        .unwrap();
    let outcome = service
        .query_at(SQL, &[], CacheMode::Use, old_view)
        .unwrap();
    assert!(!outcome.cache_hit);
    assert_eq!(
        outcome.rows,
        vec![agg_row("east", 2, int(150)), agg_row("west", 1, int(70))],
        "the late reader still sees its own generation"
    );
    assert!(outcome
        .publish_rejection
        .as_deref()
        .unwrap()
        .contains("cannot publish"));
}

#[test]
fn persisted_aggregate_entries_stay_conservative_after_reload() {
    let mut service = service();
    service.query(SQL, &[], CacheMode::Use).unwrap();
    let dir = std::env::temp_dir().join(format!(
        "cachedialect-agg-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("cache.v2");
    cachedialect::cache::save_cache_file(&path, service.cache()).unwrap();
    let mut loaded = cachedialect::cache::CacheStore::new();
    let report = cachedialect::cache::load_cache_file(&path, &mut loaded).unwrap();
    assert_eq!(report.format_version, 2);
    assert!(report.imported_entries >= 2, "one entry per group");
    assert_eq!(
        loaded.stats().active_entries,
        0,
        "imported group entries are ineligible until refreshed"
    );
    std::fs::remove_dir_all(dir).unwrap();
}
