use super::{ColumnType, Database, DatabaseError, Row};
use crate::dialect::{BusinessDayContext, ColumnRef, Query, SelectItem, Value};
use std::cmp::Ordering;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Execution {
    pub rows: Vec<Row>,
    pub evidence_rows: Vec<Row>,
    pub scanned_rows: usize,
    pub matched_rows: usize,
}

pub fn execute(
    database: &Database,
    query: &Query,
    params: &[Value],
    generation: u64,
    day: Option<&BusinessDayContext>,
) -> Result<Execution, DatabaseError> {
    let table = database
        .table(&query.table)
        .ok_or_else(|| DatabaseError::UnknownTable(query.table.clone()))?;
    validate_query(table, query)?;
    let mut matched = Vec::new();
    let mut scanned = 0;
    for (_, row) in table.visible_rows(generation) {
        scanned += 1;
        let is_match = query
            .predicate
            .evaluate(|column| row.get(column).cloned(), params, day)
            .map_err(DatabaseError::InvalidRow)?;
        if is_match {
            matched.push(row.clone());
        }
    }
    if !query.order_by.is_empty() {
        matched.sort_by(|a, b| {
            for term in &query.order_by {
                let order = a
                    .get(&term.column)
                    .unwrap_or(&Value::Null)
                    .total_cmp(b.get(&term.column).unwrap_or(&Value::Null));
                if order != Ordering::Equal {
                    return if term.descending {
                        order.reverse()
                    } else {
                        order
                    };
                }
            }
            a.get(&table.primary_key)
                .unwrap_or(&Value::Null)
                .total_cmp(b.get(&table.primary_key).unwrap_or(&Value::Null))
        });
    }
    let matched_rows = matched.len();
    if let Some(limit) = query.limit {
        matched.truncate(limit);
    }
    let rows = matched
        .iter()
        .map(|row| project(row, &query.projection))
        .collect();
    Ok(Execution {
        rows,
        evidence_rows: matched,
        scanned_rows: scanned,
        matched_rows,
    })
}

fn validate_query(table: &super::Table, query: &Query) -> Result<(), DatabaseError> {
    let mut refs = Vec::new();
    query.predicate.visit_column_refs(&mut refs);
    for column in refs {
        let schema = table
            .columns
            .get(column.base())
            .ok_or_else(|| unknown_column(table, column.base()))?;
        if let ColumnRef::BusinessDay(base) = &column {
            if schema.kind != ColumnType::Int {
                return Err(DatabaseError::InvalidRow(format!(
                    "business_day({base}) expects an integer timestamp column, found {:?}",
                    schema.kind
                )));
            }
        }
    }
    let mut referenced = Vec::new();
    referenced.extend(query.order_by.iter().map(|v| v.column.clone()));
    referenced.extend(query.projection.iter().filter_map(|v| match v {
        SelectItem::Column(c) => Some(c.clone()),
        SelectItem::All => None,
    }));
    for column in referenced {
        if !table.columns.contains_key(&column) {
            return Err(unknown_column(table, &column));
        }
    }
    Ok(())
}

fn unknown_column(table: &super::Table, column: &str) -> DatabaseError {
    DatabaseError::InvalidRow(format!(
        "query references unknown column {}.{column}",
        table.name
    ))
}

fn project(row: &Row, projection: &[SelectItem]) -> Row {
    if projection.iter().any(|v| matches!(v, SelectItem::All)) {
        return row.clone();
    }
    projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::Column(column) => Some((
                column.clone(),
                row.get(column).cloned().unwrap_or(Value::Null),
            )),
            SelectItem::All => None,
        })
        .collect()
}
