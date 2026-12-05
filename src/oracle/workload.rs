use super::compare_query;
use crate::dialect::Value;
use crate::engine::{CacheDialect, Column, ColumnType, Row, ServiceError, WriteOp};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkloadReport {
    pub operations: usize,
    pub queries: usize,
    pub writes: usize,
    pub cache_hits: u64,
    pub mismatches: usize,
    pub invalidations: u64,
    pub examined_candidates: u64,
}

pub fn run_workload(operations: usize) -> Result<WorkloadReport, ServiceError> {
    let mut service = CacheDialect::new();
    service.create_table(
        "accounts",
        "id",
        vec![
            Column::new("id", ColumnType::Int, false),
            Column::new("region", ColumnType::Text, false),
            Column::new("balance", ColumnType::Int, false),
            Column::new("note", ColumnType::Text, true),
        ],
    )?;
    let mut seed = 0x85ca_c4ed_1a1eu64;
    let mut initial = Vec::new();
    for id in 0..200i64 {
        initial.push(WriteOp::upsert(
            "accounts",
            row(
                id,
                if id % 2 == 0 { "east" } else { "west" },
                id * 10,
                "seed",
            ),
        ));
    }
    service.transact(initial)?;
    let sql = "select id,balance from accounts where region = $1 and balance between $2 and $3 order by balance desc limit 20";
    let aggregate_sql = "select region, count(*), sum(balance) from accounts group by region";
    let mut report = WorkloadReport {
        operations,
        ..WorkloadReport::default()
    };
    for step in 0..operations {
        seed = xorshift(seed);
        if seed % 5 == 0 {
            let id = (seed % 200) as i64;
            let balance = ((seed >> 8) % 5000) as i64;
            let region = if (seed >> 16) & 1 == 0 {
                "east"
            } else {
                "west"
            };
            service.transact(vec![WriteOp::upsert(
                "accounts",
                row(id, region, balance, &format!("w{step}")),
            )])?;
            report.writes += 1;
        } else if seed % 7 == 0 {
            let id = (seed % 200) as i64;
            let current = service.query(
                "select id,region,balance,note from accounts where id = $1",
                &[Value::Int(id)],
                crate::engine::CacheMode::Bypass,
            )?;
            if let Some(existing) = current.rows.first() {
                let mut changed = existing.clone();
                changed.insert("note".into(), Value::Text(format!("note-{step}")));
                service.transact(vec![WriteOp::upsert("accounts", changed)])?;
                report.writes += 1;
            }
        } else if seed % 11 == 0 {
            let comparison = compare_query(&mut service, aggregate_sql, &[])?;
            report.queries += 1;
            if !comparison.identical {
                report.mismatches += 1;
            }
        } else {
            let region = if seed & 1 == 0 { "east" } else { "west" };
            let low = ((seed >> 10) % 1000) as i64;
            let comparison = compare_query(
                &mut service,
                sql,
                &[
                    Value::Text(region.into()),
                    Value::Int(low),
                    Value::Int(low + 2000),
                ],
            )?;
            report.queries += 1;
            if !comparison.identical {
                report.mismatches += 1;
            }
        }
    }
    let stats = service.stats();
    report.cache_hits = stats.hits;
    report.invalidations = stats.invalidations;
    report.examined_candidates = stats.examined_candidates;
    Ok(report)
}

fn row(id: i64, region: &str, balance: i64, note: &str) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Int(balance)),
        ("note".into(), Value::Text(note.into())),
    ])
}

fn xorshift(mut value: u64) -> u64 {
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    value
}
