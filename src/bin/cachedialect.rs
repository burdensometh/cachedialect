use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::oracle::{audit_cache, run_join_workload, run_workload};
use std::collections::BTreeMap;

fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let result = match args.first().map(String::as_str) {
        Some("demo") | None => demo(),
        Some("join") => join_demo(),
        Some("workload") => {
            let operations = args.get(1).and_then(|v| v.parse().ok()).unwrap_or(2000);
            match run_workload(operations) {
                Ok(report) => {
                    println!("operations={} queries={} writes={} hits={} invalidations={} candidates={} mismatches={}", report.operations, report.queries, report.writes, report.cache_hits, report.invalidations, report.examined_candidates, report.mismatches);
                    Ok(())
                }
                Err(error) => Err(error.to_string()),
            }
        }
        Some("joinworkload") => {
            let operations = args.get(1).and_then(|v| v.parse().ok()).unwrap_or(2000);
            match run_join_workload(operations) {
                Ok(report) => {
                    println!("operations={} queries={} writes={} hits={} invalidations={} candidates={} mismatches={}", report.operations, report.queries, report.writes, report.cache_hits, report.invalidations, report.examined_candidates, report.mismatches);
                    Ok(())
                }
                Err(error) => Err(error.to_string()),
            }
        }
        Some(other) => Err(format!(
            "unknown command {other:?}; use demo, join, workload [operations], or joinworkload [operations]"
        )),
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn demo() -> Result<(), String> {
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
        .map_err(|e| e.to_string())?;
    service
        .transact(vec![
            WriteOp::upsert("users", user(1, 24, "Ada", "first")),
            WriteOp::upsert("users", user(2, 17, "Lin", "second")),
        ])
        .map_err(|e| e.to_string())?;
    let q1 = service
        .query(
            "SELECT id,name FROM users WHERE age >= $1 AND age <= $2 ORDER BY id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .map_err(|e| e.to_string())?;
    println!("first cache_hit={} rows={:?}", q1.cache_hit, q1.rows);
    let q2 = service
        .query(
            "select id,name from users where age <= $2 and age >= $1 order by id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .map_err(|e| e.to_string())?;
    println!(
        "equivalent cache_hit={} entry={:?}",
        q2.cache_hit, q2.cache_entry_id
    );
    service
        .transact(vec![WriteOp::upsert(
            "users",
            user(1, 24, "Ada", "changed unread note"),
        )])
        .map_err(|e| e.to_string())?;
    let q3 = service
        .query(
            "select id,name from users where age >= $1 and age <= $2 order by id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .map_err(|e| e.to_string())?;
    println!("unread-column cache_hit={}", q3.cache_hit);
    service
        .transact(vec![WriteOp::upsert(
            "users",
            user(2, 18, "Lin", "entered range"),
        )])
        .map_err(|e| e.to_string())?;
    let q4 = service
        .query(
            "select id,name from users where age >= $1 and age <= $2 order by id",
            &[Value::Int(18), Value::Int(30)],
            CacheMode::Use,
        )
        .map_err(|e| e.to_string())?;
    println!("range-entry cache_hit={} rows={:?}", q4.cache_hit, q4.rows);
    let audit = audit_cache(&service);
    println!(
        "generation={} watermark={} safe={} entries={} invalidations={}",
        audit.database_generation,
        audit.feed_watermark,
        audit.feed_safe,
        audit.entries.len(),
        audit.stats.invalidations
    );
    Ok(())
}

fn user(id: i64, age: i64, name: &str, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn join_demo() -> Result<(), String> {
    let mut service = CacheDialect::new();
    service
        .create_table(
            "users",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("plan_id", ColumnType::Int, false),
                Column::new("region", ColumnType::Text, false),
                Column::new("name", ColumnType::Text, false),
            ],
        )
        .map_err(|e| e.to_string())?;
    service
        .create_table(
            "plans",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("tier", ColumnType::Text, false),
                Column::new("price", ColumnType::Int, false),
            ],
        )
        .map_err(|e| e.to_string())?;
    let upsert_user = |id: i64, plan_id: i64, region: &str, name: &str| {
        WriteOp::upsert(
            "users",
            BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("plan_id".into(), Value::Int(plan_id)),
                ("region".into(), Value::Text(region.into())),
                ("name".into(), Value::Text(name.into())),
            ]),
        )
    };
    let upsert_plan = |id: i64, tier: &str, price: i64| {
        WriteOp::upsert(
            "plans",
            BTreeMap::from([
                ("id".into(), Value::Int(id)),
                ("tier".into(), Value::Text(tier.into())),
                ("price".into(), Value::Int(price)),
            ]),
        )
    };
    service
        .transact(vec![
            upsert_plan(1, "gold", 100),
            upsert_plan(2, "silver", 50),
            upsert_user(10, 1, "east", "Ada"),
            upsert_user(11, 2, "west", "Lin"),
        ])
        .map_err(|e| e.to_string())?;
    let sql = "select name, tier from users join plans on users.plan_id = plans.id \
               where region = 'east' order by name";
    let q1 = service
        .query(sql, &[], CacheMode::Use)
        .map_err(|e| e.to_string())?;
    println!("join first cache_hit={} rows={:?}", q1.cache_hit, q1.rows);
    let q2 = service
        .query(
            "select name, tier from users join plans on plans.id = users.plan_id \
             where region = 'east' order by name",
            &[],
            CacheMode::Use,
        )
        .map_err(|e| e.to_string())?;
    println!(
        "join equivalent cache_hit={} entry={:?}",
        q2.cache_hit, q2.cache_entry_id
    );
    // A west-only user joins plan 2, so editing plan 2 must not touch the east
    // result: its join key is not a candidate for the east query.
    service
        .transact(vec![upsert_plan(2, "bronze", 40)])
        .map_err(|e| e.to_string())?;
    let q3 = service
        .query(sql, &[], CacheMode::Use)
        .map_err(|e| e.to_string())?;
    println!("unrelated-region plan edit cache_hit={}", q3.cache_hit);
    // Inserting an east user into plan 1 changes the east result.
    service
        .transact(vec![upsert_user(12, 1, "east", "Zoe")])
        .map_err(|e| e.to_string())?;
    let q4 = service
        .query(sql, &[], CacheMode::Use)
        .map_err(|e| e.to_string())?;
    println!(
        "east user entered cache_hit={} rows={:?}",
        q4.cache_hit, q4.rows
    );
    let audit = audit_cache(&service);
    println!(
        "generation={} watermark={} safe={} entries={} invalidations={}",
        audit.database_generation,
        audit.feed_watermark,
        audit.feed_safe,
        audit.entries.len(),
        audit.stats.invalidations
    );
    Ok(())
}
