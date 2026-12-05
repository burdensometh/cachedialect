//! Randomized workload over the headline disjunctive predicate
//! `region = 'east' OR balance BETWEEN 10 AND 20`.
//!
//! After every write the differential oracle re-derives each cache decision
//! from the full predicate, so the optimized invalidation conclusions are
//! cross-checked item by item against the reference. Cache contents are also
//! compared against a no-cache execution on every query. The pseudo-random
//! generator is fixed and uses no host randomness so runs are reproducible.

use super::compare_query;
use super::differential::{audit_changes, DifferentialReport, ObservedChange};
use crate::dialect::Value;
use crate::engine::{CacheDialect, Column, ColumnType, Row, ServiceError, WriteOp};
use std::collections::{BTreeMap, BTreeSet};

pub const DISJUNCTIVE_SQL: &str =
    "select id from accounts where region = 'east' or balance between 10 and 20 order by id";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DisjunctiveReport {
    pub operations: usize,
    pub queries: usize,
    pub writes: usize,
    pub result_mismatches: usize,
    pub differential: DifferentialReport,
}

pub fn run_disjunctive_workload(operations: usize) -> Result<DisjunctiveReport, ServiceError> {
    let mut service = CacheDialect::new();
    service.create_table(
        "accounts",
        "id",
        vec![
            Column::new("id", ColumnType::Int, false),
            Column::new("region", ColumnType::Text, false),
            Column::new("balance", ColumnType::Int, false),
        ],
    )?;

    // Mirror of the live table so each change's old and new images are known
    // independently of the change-feed plumbing.
    let mut mirror: BTreeMap<i64, Row> = BTreeMap::new();
    let mut seed = 0x0b1d_e571_0001u64;
    let mut report = DisjunctiveReport {
        operations,
        ..DisjunctiveReport::default()
    };

    for step in 0..operations {
        seed = xorshift(seed);
        let id = (seed % 64) as i64;
        if step % 4 == 3 {
            // Query path: verify cached rows against bypass execution.
            let comparison = compare_query(&mut service, DISJUNCTIVE_SQL, &[])?;
            report.queries += 1;
            if !comparison.identical {
                report.result_mismatches += 1;
            }
        } else {
            let region = if seed & 1 == 0 { "east" } else { "west" };
            // Balance deliberately spans below, inside and above the 10..=20
            // branch so rows enter, leave and cross between branches.
            let balance = ((seed >> 7) % 40) as i64;
            let row = account(id, region, balance);
            let previous = mirror.get(&id).cloned();
            let changed = changed_columns(previous.as_ref(), &row);
            let changes = vec![ObservedChange {
                table: "accounts",
                old: previous.as_ref(),
                new: Some(&row),
                changed_columns: &changed,
            }];
            let audit = audit_changes(service.cache(), &changes);
            if !audit.sound() {
                report.differential.merge(&audit);
                return Ok(report);
            }
            service.transact(vec![WriteOp::upsert("accounts", row.clone())])?;
            mirror.insert(id, row);
            report.writes += 1;
            report.differential.merge(&audit);
        }
    }

    // Final end-to-end sanity: cached and bypass results must be identical.
    let comparison = compare_query(&mut service, DISJUNCTIVE_SQL, &[])?;
    if !comparison.identical {
        report.result_mismatches += 1;
    }
    Ok(report)
}

fn account(id: i64, region: &str, balance: i64) -> Row {
    BTreeMap::from([
        ("id".into(), Value::Int(id)),
        ("region".into(), Value::Text(region.into())),
        ("balance".into(), Value::Int(balance)),
    ])
}

fn changed_columns(old: Option<&Row>, new: &Row) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for (column, value) in new {
        if old
            .map(|row| row.get(column) != Some(value))
            .unwrap_or(true)
        {
            out.insert(column.clone());
        }
    }
    out
}

fn xorshift(mut value: u64) -> u64 {
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    value
}
