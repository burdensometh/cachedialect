use cachedialect::dialect::Value;
use cachedialect::engine::{CacheDialect, CacheMode, Column, ColumnType, Row, WriteOp};
use cachedialect::oracle::{audit_cache, run_workload};
use std::collections::BTreeMap;

fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let result = match args.first().map(String::as_str) {
        Some("demo") | None => demo(),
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
        Some(other) => Err(format!(
            "unknown command {other:?}; use demo or workload [operations]"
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
    service
        .create_table(
            "accounts",
            "id",
            vec![
                Column::new("id", ColumnType::Int, false),
                Column::new("region", ColumnType::Text, false),
                Column::new("balance", ColumnType::Int, true),
            ],
        )
        .map_err(|e| e.to_string())?;
    service
        .transact(vec![
            WriteOp::upsert("accounts", account(1, "east", 100)),
            WriteOp::upsert("accounts", account(2, "east", 50)),
            WriteOp::upsert("accounts", account(3, "west", 70)),
        ])
        .map_err(|e| e.to_string())?;
    let aggregate = "select region, count(*), sum(balance) from accounts group by region";
    let a1 = service
        .query(aggregate, &[], CacheMode::Use)
        .map_err(|e| e.to_string())?;
    println!("aggregate cache_hit={} rows={:?}", a1.cache_hit, a1.rows);
    let a2 = service
        .query(aggregate, &[], CacheMode::Use)
        .map_err(|e| e.to_string())?;
    println!("aggregate cache_hit={}", a2.cache_hit);
    service
        .transact(vec![WriteOp::upsert("accounts", account(4, "east", 25))])
        .map_err(|e| e.to_string())?;
    let a3 = service
        .query(aggregate, &[], CacheMode::Use)
        .map_err(|e| e.to_string())?;
    println!(
        "east-only change: cache_hit={} rows={:?} (west group stayed cached)",
        a3.cache_hit, a3.rows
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

fn user(id: i64, age: i64, name: &str, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("age".into(), Value::Int(age)),
        ("name".into(), Value::Text(name.into())),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn account(id: i64, region: &str, balance: i64) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Int(balance)),
    ])
}
