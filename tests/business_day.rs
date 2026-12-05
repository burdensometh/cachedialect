use cachedialect::cache::{load_cache_file, save_cache_file, write_v1_sample, CacheStore};
use cachedialect::dependency::analyze_query;
use cachedialect::dialect::{
    epoch_day_from_civil, parse_query, BusinessDayContext, CalendarRules, Value, SECONDS_PER_DAY,
};
use cachedialect::engine::{
    CacheDialect, CacheMode, Column, ColumnType, QueryOutcome, Row, WriteOp,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

/// Timestamp (epoch seconds) for a civil date-time in UTC.
fn ts(year: i64, month: i64, day: i64, hour: i64, minute: i64) -> i64 {
    epoch_day_from_civil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60
}

fn event(id: i64, created_at: i64, label: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("created_at".into(), Value::Int(created_at)),
        ("label".into(), Value::Text(label.into())),
    ])
}

/// Events whose business day depends on the interpreting timezone:
/// - id 1: 2026-12-09 16:30 UTC -> UTC day 12-09, UTC+8 day 12-10
/// - id 2: 2026-12-09 10:00 UTC -> day 12-09 in both
/// - id 3: 2026-12-12 09:00 UTC (Saturday) -> rolls to Monday 12-14 in both
/// - id 4: 2026-12-10 09:00 UTC -> day 12-10 in both
fn service() -> CacheDialect {
    fresh_service()
}

fn fresh_service() -> CacheDialect {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "events",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("created_at", ColumnType::Int, false),
                Column::new("label", ColumnType::Text, true),
            ],
        )
        .unwrap();
    service
        .transact(vec![
            WriteOp::upsert("events", event(1, ts(2026, 12, 9, 16, 30), "alpha")),
            WriteOp::upsert("events", event(2, ts(2026, 12, 9, 10, 0), "beta")),
            WriteOp::upsert("events", event(3, ts(2026, 12, 12, 9, 0), "gamma")),
            WriteOp::upsert("events", event(4, ts(2026, 12, 10, 9, 0), "delta")),
        ])
        .unwrap();
    service
}

fn ids(outcome: &QueryOutcome) -> Vec<i64> {
    outcome
        .rows
        .iter()
        .map(|row| match row.get("id") {
            Some(Value::Int(id)) => *id,
            other => panic!("expected id column, got {other:?}"),
        })
        .collect()
}

fn day_query(date: &str) -> String {
    format!("select id from events where business_day(created_at) = '{date}' order by id")
}

#[test]
fn business_day_is_interpreted_in_the_session_timezone() {
    let mut service = service();
    service.set_session_timezone_minutes(480).unwrap();

    let first = service
        .query(&day_query("2026-12-10"), &[], CacheMode::Use)
        .unwrap();
    assert!(!first.cache_hit);
    assert_eq!(ids(&first), vec![1, 4]);

    // Identical SQL and parameters under the same context hit.
    let repeat = service
        .query(&day_query("2026-12-10"), &[], CacheMode::Use)
        .unwrap();
    assert!(repeat.cache_hit);
    assert_eq!(ids(&repeat), vec![1, 4]);

    // A different session timezone is a different interpretation: it must
    // miss and can return different rows for the same SQL and parameters.
    service.set_session_timezone_minutes(0).unwrap();
    let utc = service
        .query(&day_query("2026-12-10"), &[], CacheMode::Use)
        .unwrap();
    assert!(!utc.cache_hit);
    assert_eq!(ids(&utc), vec![4]);
    let utc_previous = service
        .query(&day_query("2026-12-09"), &[], CacheMode::Use)
        .unwrap();
    assert_eq!(ids(&utc_previous), vec![1, 2]);

    // Switching back finds the original entry again: both interpretations
    // coexist under separate cache keys.
    service.set_session_timezone_minutes(480).unwrap();
    let again = service
        .query(&day_query("2026-12-10"), &[], CacheMode::Use)
        .unwrap();
    assert!(again.cache_hit);
    assert_eq!(ids(&again), vec![1, 4]);

    // Queries outside the business-day surface are indifferent to the
    // session timezone: the same entry serves every timezone.
    let plain_sql = "select id from events where id >= 1 order by id";
    service.query(plain_sql, &[], CacheMode::Use).unwrap();
    service.set_session_timezone_minutes(0).unwrap();
    assert!(service.query(plain_sql, &[], CacheMode::Use).unwrap().cache_hit);
}

#[test]
fn weekend_days_roll_forward_to_the_next_business_day() {
    let mut service = service();
    service.set_session_timezone_minutes(0).unwrap();
    // id 3 was created on Saturday 2026-12-12; its business day is Monday.
    let monday = service
        .query(&day_query("2026-12-14"), &[], CacheMode::Use)
        .unwrap();
    assert_eq!(ids(&monday), vec![3]);
    let saturday = service
        .query(&day_query("2026-12-12"), &[], CacheMode::Use)
        .unwrap();
    assert!(saturday.rows.is_empty());
}

#[test]
fn calendar_updates_only_affect_referencing_results() {
    let mut service = service();
    service.set_session_timezone_minutes(480).unwrap();
    let plain_sql = "select id from events where id >= 1 order by id";
    let day_sql = day_query("2026-12-10");

    service.query(plain_sql, &[], CacheMode::Use).unwrap();
    service.query(&day_sql, &[], CacheMode::Use).unwrap();
    assert!(service.query(&day_sql, &[], CacheMode::Use).unwrap().cache_hit);

    // A read view opened now keeps calendar version 1 for its lifetime.
    let old_view = service.begin_read();

    // 2026-12-10 becomes a holiday: the business day rolls to 2026-12-11.
    let version = service.update_calendar(|rules| {
        rules.holidays.insert(epoch_day_from_civil(2026, 12, 10));
    });
    assert_eq!(version, 2);

    // Referencing results re-execute under the new calendar version.
    let after = service.query(&day_sql, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert!(after.rows.is_empty());
    let rolled = service
        .query(&day_query("2026-12-11"), &[], CacheMode::Use)
        .unwrap();
    assert_eq!(ids(&rolled), vec![1, 4]);

    // Results that do not reference the calendar are not affected at all.
    let plain = service.query(plain_sql, &[], CacheMode::Use).unwrap();
    assert!(plain.cache_hit);
    assert_eq!(ids(&plain), vec![1, 2, 3, 4]);

    // The read that started before the update keeps its original
    // interpretation and still hits the version-1 entry.
    let old = service
        .query_at(&day_sql, &[], CacheMode::Use, old_view)
        .unwrap();
    assert!(old.cache_hit);
    assert_eq!(ids(&old), vec![1, 4]);
}

#[test]
fn crossing_midnight_moves_new_queries_but_not_started_reads() {
    let mut service = service();
    service.set_session_timezone_minutes(0).unwrap();
    service.set_clock(ts(2026, 12, 9, 23, 0));
    let sql = "select id from events where business_day(created_at) = current_business_day order by id";

    let before = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!before.cache_hit);
    assert_eq!(ids(&before), vec![1, 2]);
    assert!(service.query(sql, &[], CacheMode::Use).unwrap().cache_hit);

    // A read that starts now keeps 2026-12-09 as its current business day.
    let started = service.begin_read();

    // Cross midnight: new queries adopt the new business day.
    service.advance_clock(2 * 3600);
    let after = service.query(sql, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(ids(&after), vec![4]);

    // The read that had already started keeps its original interpretation.
    let kept = service.query_at(sql, &[], CacheMode::Use, started).unwrap();
    assert!(kept.cache_hit);
    assert_eq!(ids(&kept), vec![1, 2]);
}

#[test]
fn business_day_evidence_drives_invalidation() {
    let mut service = service();
    service.set_session_timezone_minutes(480).unwrap();
    let sql = day_query("2026-12-10");
    assert_eq!(
        ids(&service.query(&sql, &[], CacheMode::Use).unwrap()),
        vec![1, 4]
    );

    // An update to an unread column preserves the entry.
    service
        .transact(vec![WriteOp::upsert(
            "events",
            event(2, ts(2026, 12, 9, 10, 0), "beta-2"),
        )])
        .unwrap();
    assert!(service.query(&sql, &[], CacheMode::Use).unwrap().cache_hit);

    // Moving a row into the business day invalidates the entry even though
    // the row was absent from the cached output.
    service
        .transact(vec![WriteOp::upsert(
            "events",
            event(2, ts(2026, 12, 9, 17, 0), "beta-3"),
        )])
        .unwrap();
    let after = service.query(&sql, &[], CacheMode::Use).unwrap();
    assert!(!after.cache_hit);
    assert_eq!(ids(&after), vec![1, 2, 4]);
}

#[test]
fn business_day_queries_require_an_explicit_session_timezone() {
    let mut service = service();
    let error = service
        .query(&day_query("2026-12-10"), &[], CacheMode::Use)
        .unwrap_err();
    assert!(error.to_string().contains("session timezone"), "{error}");
    let error = service
        .query(
            "select id from events where business_day(created_at) = current_business_day",
            &[],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(error.to_string().contains("session timezone"), "{error}");

    // Queries outside the business-day surface do not need a timezone.
    let plain = service
        .query("select id from events where id >= 1", &[], CacheMode::Use)
        .unwrap();
    assert_eq!(plain.rows.len(), 4);

    // Nonsense offsets are rejected instead of being silently applied.
    assert!(service.set_session_timezone_minutes(9999).is_err());
}

#[test]
fn reopened_records_reexecute_from_source_without_context() {
    let mut service = service();
    service.set_session_timezone_minutes(480).unwrap();
    let sql = day_query("2026-12-10");
    service.query(&sql, &[], CacheMode::Use).unwrap();

    let dir = temp_dir("business-day-persist");
    let path = dir.join("cache.v3");
    save_cache_file(&path, service.cache()).unwrap();

    // Reopen into a fresh service with the same data and the same session
    // timezone: the imported record carries its day context in the key, but
    // without executable evidence it must not be served.
    let mut reopened = fresh_service();
    reopened.set_session_timezone_minutes(480).unwrap();
    let mut store = CacheStore::new();
    let report = load_cache_file(&path, &mut store).unwrap();
    assert_eq!(report.format_version, 3);
    assert_eq!(report.imported_entries, 1);
    assert_eq!(report.reusable_entries, 0);
    *reopened.cache_mut() = store;

    let first = reopened.query(&sql, &[], CacheMode::Use).unwrap();
    assert!(!first.cache_hit, "reopened record must re-execute from source");
    assert_eq!(ids(&first), vec![1, 4]);
    // The refreshed result is published and serves subsequent reads.
    assert!(reopened.query(&sql, &[], CacheMode::Use).unwrap().cache_hit);

    // A v1 record has no context evidence at all; it is likewise ineligible.
    let v1 = dir.join("cache.v1");
    write_v1_sample(&v1, "events", "legacy-business-day", &[event(1, 0, "x")]).unwrap();
    let mut legacy = fresh_service();
    legacy.set_session_timezone_minutes(480).unwrap();
    let mut store = CacheStore::new();
    let report = load_cache_file(&v1, &mut store).unwrap();
    assert_eq!(report.format_version, 1);
    assert_eq!(report.reusable_entries, 0);
    *legacy.cache_mut() = store;
    assert!(!legacy.query(&sql, &[], CacheMode::Use).unwrap().cache_hit);

    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn evidence_without_day_context_is_not_reusable() {
    let query = parse_query(&day_query("2026-12-10")).unwrap();
    let without = analyze_query(&query, &[], &[], "id", None).unwrap();
    assert!(!without.reusable_semantically());
    let context = BusinessDayContext {
        timezone_minutes: 480,
        calendar_version: 1,
        calendar: CalendarRules::default(),
    };
    let with = analyze_query(&query, &[], &[], "id", Some(context)).unwrap();
    assert!(with.reusable_semantically());
}

#[test]
fn unsupported_business_day_surface_is_rejected() {
    // Projection and ORDER BY do not support the function; the parser
    // refuses to guess.
    assert!(parse_query("select business_day(created_at) from events").is_err());
    assert!(parse_query("select id from events order by business_day(created_at)").is_err());

    // business_day expects an integer timestamp column.
    let mut service = CacheDialect::new();
    service
        .create_table(
            "notes",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("body", ColumnType::Text, false),
            ],
        )
        .unwrap();
    service.set_session_timezone_minutes(0).unwrap();
    let error = service
        .query(
            "select id from notes where business_day(body) = '2026-12-10'",
            &[],
            CacheMode::Use,
        )
        .unwrap_err();
    assert!(error.to_string().contains("integer timestamp"), "{error}");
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
