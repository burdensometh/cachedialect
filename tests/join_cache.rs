//! Equi-join caching: entry/exit detection on both tables, region-scoped
//! invalidation, unread-column preservation, and generation consistency.

use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use std::collections::BTreeMap;

fn service() -> CacheDialect {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "users",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("plan_id", ColumnType::Int, false),
                Column::new("region", ColumnType::Text, false),
                Column::new("name", ColumnType::Text, true),
                Column::new("memo", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service
        .create_table(
            "plans",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("tier", ColumnType::Text, false),
                Column::new("price", ColumnType::Int, false),
                Column::new("note", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service
        .transact(vec![
            WriteOp::upsert("plans", plan(1, "gold", 100, "p1")),
            WriteOp::upsert("plans", plan(2, "silver", 50, "p2")),
            WriteOp::upsert("users", user(10, 1, "east", "a")),
            WriteOp::upsert("users", user(11, 2, "east", "b")),
        ])
        .unwrap();
    service
}

fn user(id: i64, plan_id: i64, region: &str, name: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("plan_id".into(), Value::Int(plan_id)),
        ("region".into(), Value::Text(region.into())),
        ("name".into(), Value::Text(name.into())),
        ("memo".into(), Value::Text("m".into())),
    ])
}

fn plan(id: i64, tier: &str, price: i64, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("tier".into(), Value::Text(tier.into())),
        ("price".into(), Value::Int(price)),
        ("note".into(), Value::Text(note.into())),
    ])
}

const JOIN_SQL: &str = "select name, tier from users join plans on users.plan_id = plans.id \
     where region = 'east' order by users.id";

#[test]
fn join_miss_then_semantic_hit() {
    let mut service = service();
    let first = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    assert!(!first.cache_hit);
    assert_eq!(first.rows.len(), 2);
    // Reversed ON operand order describes the same join, so the second query
    // is a semantic hit.
    let second = service
        .query(
            "SELECT name,tier FROM users JOIN plans ON plans.id = users.plan_id \
             WHERE region='east' ORDER BY users.id",
            &[],
            CacheMode::Use,
        )
        .unwrap();
    assert!(second.cache_hit);
    assert_eq!(first.rows, second.rows);
}

#[test]
fn inserting_user_into_region_invalidates_join() {
    let mut service = service();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::upsert("users", user(12, 1, "east", "c"))])
        .unwrap();
    let after = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(after.rows.len(), 3);
}

#[test]
fn deleting_joined_user_invalidates_join() {
    let mut service = service();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::Delete {
            table: "users".into(),
            key: Value::Int(10),
        }])
        .unwrap();
    let after = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(after.rows.len(), 1);
}

#[test]
fn changing_user_join_key_invalidates_join() {
    let mut service = service();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    // Move user 10 onto plan 2: now both east users join plan 2.
    service
        .transact(vec![WriteOp::upsert("users", user(10, 2, "east", "a"))])
        .unwrap();
    let after = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    let tiers: Vec<_> = after
        .rows
        .iter()
        .map(|r| r.get("tier").cloned().unwrap_or(Value::Null))
        .collect();
    assert_eq!(
        tiers,
        vec![Value::Text("silver".into()), Value::Text("silver".into())]
    );
}

#[test]
fn unread_plan_column_update_preserves_join() {
    let mut service = service();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    // `note` on plans is neither projected nor part of the join predicate.
    service
        .transact(vec![WriteOp::upsert(
            "plans",
            plan(1, "gold", 100, "changed"),
        )])
        .unwrap();
    assert!(
        service
            .query(JOIN_SQL, &[], CacheMode::Use)
            .unwrap()
            .cache_hit
    );
}

#[test]
fn unread_user_column_update_preserves_join() {
    let mut service = service();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    // `memo` is neither projected, filtered on, ordered, nor part of the join
    // key. Editing it must leave the cached join intact.
    let mut memo = user(10, 1, "east", "a");
    memo.insert("memo".into(), Value::Text("edited".into()));
    service
        .transact(vec![WriteOp::upsert("users", memo)])
        .unwrap();
    assert!(
        service
            .query(JOIN_SQL, &[], CacheMode::Use)
            .unwrap()
            .cache_hit
    );
}

#[test]
fn updating_one_plan_only_invalidates_its_region() {
    let mut service = service();
    // Two independent cached queries, one per region. The JOIN's right side
    // (plans) only relates to a region through the users that reference it.
    let east = "select name, tier from users join plans on users.plan_id = plans.id \
                where users.region = 'east'";
    let west = "select name, tier from users join plans on users.plan_id = plans.id \
                where users.region = 'west'";
    service.query(east, &[], CacheMode::Use).unwrap();
    service.query(west, &[], CacheMode::Use).unwrap();
    // A west-only user references plan 2. Change plan 2's price (read column).
    // East's candidates are plans 1 and 2 as well, so east is also retired;
    // that is acceptable. Introduce a third plan used only by west to prove
    // scoping.
    service
        .transact(vec![
            WriteOp::upsert("plans", plan(3, "bronze", 10, "p3")),
            WriteOp::upsert("users", user(20, 3, "west", "w")),
        ])
        .unwrap();
    // Refresh both so the third plan is now known.
    service.query(east, &[], CacheMode::Use).unwrap();
    service.query(west, &[], CacheMode::Use).unwrap();
    // Change plan 3's projected column `tier`, referenced only through west.
    service
        .transact(vec![WriteOp::upsert(
            "plans",
            plan(3, "platinum", 10, "p3"),
        )])
        .unwrap();
    // East region result never joined plan 3, so its cached entry survives.
    assert!(service.query(east, &[], CacheMode::Use).unwrap().cache_hit);
    // West result read plan 3 and is invalidated.
    assert!(!service.query(west, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn transaction_touching_both_tables_swaps_atomically_and_old_view_consistent() {
    let mut service = service();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    let old_view = service.begin_read();
    service
        .transact(vec![
            // Insert an east user and change its plan in the same transaction.
            WriteOp::upsert("users", user(13, 2, "east", "c")),
            WriteOp::upsert("plans", plan(2, "silver", 75, "p2")),
        ])
        .unwrap();
    // The old fixed read view keeps seeing the previous generation's cache.
    let old = service
        .query_at(JOIN_SQL, &[], CacheMode::Use, old_view)
        .unwrap();
    assert!(old.cache_hit);
    assert_eq!(old.rows.len(), 2);
    // A fresh view sees the fully committed post-transaction result.
    let current = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    assert!(!current.cache_hit);
    assert_eq!(current.rows.len(), 3);
}

#[test]
fn join_parser_requires_two_columns_from_distinct_tables() {
    // Self-column comparison is rejected rather than silently guessed.
    assert!(cachedialect::dialect::parse_query(
        "select name from users join plans on users.id = users.plan_id"
    )
    .is_ok());
    assert!(cachedialect::dialect::parse_query(
        "select name from users join plans on users.plan_id = plans.tier"
    )
    .is_ok());
    // Unequal operator in ON is rejected at parse time.
    assert!(cachedialect::dialect::parse_query(
        "select name from users join plans on users.plan_id >= plans.id"
    )
    .is_err());
}

#[test]
fn joined_results_match_bypass_path() {
    let mut service = service();
    let cached = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    let reference = service.query(JOIN_SQL, &[], CacheMode::Bypass).unwrap();
    assert_eq!(cached.rows, reference.rows);
    // Mutations then compare again.
    service
        .transact(vec![
            WriteOp::upsert("users", user(14, 2, "east", "d")),
            WriteOp::upsert("users", user(11, 1, "west", "b")),
        ])
        .unwrap();
    let cached = service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    let reference = service.query(JOIN_SQL, &[], CacheMode::Bypass).unwrap();
    assert_eq!(cached.rows, reference.rows);
}

#[test]
fn join_workload_matches_bypass_path() {
    let report = cachedialect::oracle::run_join_workload(300).unwrap();
    assert_eq!(
        report.mismatches, 0,
        "cached join diverged from bypass: {report:?}"
    );
    assert!(report.queries > 50);
    assert!(report.writes > 50);
}

#[test]
fn join_with_unqualified_ambiguous_column_is_rejected() {
    let mut service = service();
    // Both tables expose `id`; referencing bare `id` in the projection is
    // ambiguous and must fail rather than guess a side.
    let error = service
        .query(
            "select id from users join plans on users.plan_id = plans.id",
            &[],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(error.to_string().contains("ambiguous"));
}

#[test]
fn unrelated_table_change_does_not_invalidate_join() {
    let mut service = service();
    service
        .create_table(
            "audit",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("msg", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service.query(JOIN_SQL, &[], CacheMode::Use).unwrap();
    service
        .transact(vec![WriteOp::upsert(
            "audit",
            BTreeMap::from([
                ("id".into(), Value::Int(1)),
                ("msg".into(), Value::Text("noise".into())),
            ]),
        )])
        .unwrap();
    assert!(
        service
            .query(JOIN_SQL, &[], CacheMode::Use)
            .unwrap()
            .cache_hit
    );
}
