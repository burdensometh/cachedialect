use super::compare_query;
use crate::dialect::Value;
use crate::engine::{CacheDialect, Column, ColumnType, Row, ServiceError, WriteOp};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JoinWorkloadReport {
    pub operations: usize,
    pub queries: usize,
    pub writes: usize,
    pub cache_hits: u64,
    pub mismatches: usize,
    pub invalidations: u64,
    pub examined_candidates: u64,
}

const JOIN_SQL: &str = "select name, tier from users join plans on users.plan_id = plans.id \
     where region = $1 and tier = $2 order by name limit 10";

pub fn run_join_workload(operations: usize) -> Result<JoinWorkloadReport, ServiceError> {
    let mut service = CacheDialect::new();
    service.create_table(
        "users",
        "id",
        vec![
            Column::new("id", ColumnType::Int, false),
            Column::new("plan_id", ColumnType::Int, false),
            Column::new("region", ColumnType::Text, false),
            Column::new("name", ColumnType::Text, false),
            Column::new("memo", ColumnType::Text, true),
        ],
    )?;
    service.create_table(
        "plans",
        "id",
        vec![
            Column::new("id", ColumnType::Int, false),
            Column::new("tier", ColumnType::Text, false),
            Column::new("price", ColumnType::Int, false),
            Column::new("note", ColumnType::Text, true),
        ],
    )?;
    let mut seed = 0x5eed_ea7cu64;
    let mut initial = Vec::new();
    for id in 0..40i64 {
        initial.push(WriteOp::upsert(
            "plans",
            plan(id, tier(id), id * 10, "seed"),
        ));
    }
    for id in 0..200i64 {
        initial.push(WriteOp::upsert(
            "users",
            user(
                id,
                id % 40,
                if id % 2 == 0 { "east" } else { "west" },
                &format!("u{id}"),
            ),
        ));
    }
    service.transact(initial)?;
    let mut report = JoinWorkloadReport {
        operations,
        ..JoinWorkloadReport::default()
    };
    for step in 0..operations {
        seed = xorshift(seed);
        match seed % 6 {
            0 => {
                let id = (seed % 200) as i64;
                let plan_id = (seed >> 8) % 40;
                let region = if (seed >> 16) & 1 == 0 {
                    "east"
                } else {
                    "west"
                };
                service.transact(vec![WriteOp::upsert(
                    "users",
                    user(id, plan_id as i64, region, &format!("u{id}-{step}")),
                )])?;
                report.writes += 1;
            }
            1 => {
                let id = (seed % 40) as i64;
                service.transact(vec![WriteOp::upsert(
                    "plans",
                    plan(id, tier(id), (seed >> 4) as i64 % 5000, &format!("p{step}")),
                )])?;
                report.writes += 1;
            }
            2 => {
                let id = (seed % 40) as i64;
                // Unread-column churn on the right table.
                service.transact(vec![WriteOp::upsert(
                    "plans",
                    plan(id, tier(id), id * 10, &format!("note-{step}")),
                )])?;
                report.writes += 1;
            }
            3 => {
                let id = (seed % 200) as i64;
                let plan_id = (seed >> 8) % 40;
                let region = if (seed >> 16) & 1 == 0 {
                    "east"
                } else {
                    "west"
                };
                let mut current = user(id, plan_id as i64, region, &format!("u{id}"));
                current.insert("memo".into(), Value::Text(format!("memo-{step}")));
                service.transact(vec![WriteOp::upsert("users", current)])?;
                report.writes += 1;
            }
            4 => {
                let id = (seed % 200) as i64;
                let present = service.query(
                    "select id from users where id = $1",
                    &[Value::Int(id)],
                    crate::engine::CacheMode::Bypass,
                )?;
                if present.rows.is_empty() {
                    continue;
                }
                service.transact(vec![WriteOp::Delete {
                    table: "users".into(),
                    key: Value::Int(id),
                }])?;
                report.writes += 1;
            }
            _ => {
                let region = if seed & 1 == 0 { "east" } else { "west" };
                let tier = tier(((seed >> 8) % 40) as i64);
                let comparison = compare_query(
                    &mut service,
                    JOIN_SQL,
                    &[Value::Text(region.into()), Value::Text(tier.into())],
                )?;
                report.queries += 1;
                if !comparison.identical {
                    report.mismatches += 1;
                }
            }
        }
    }
    let stats = service.stats();
    report.cache_hits = stats.hits;
    report.invalidations = stats.invalidations;
    report.examined_candidates = stats.examined_candidates;
    Ok(report)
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

fn tier(id: i64) -> &'static str {
    ["gold", "silver", "bronze"][(id % 3) as usize]
}

fn xorshift(mut value: u64) -> u64 {
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    value
}
