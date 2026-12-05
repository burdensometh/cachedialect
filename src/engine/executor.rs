use super::{ColumnType, Database, DatabaseError, Row};
use crate::dialect::{compare_values, encode_values, Query, SelectItem, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Execution {
    pub rows: Vec<Row>,
    pub evidence_rows: Vec<Row>,
    pub scanned_rows: usize,
    pub matched_rows: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateExecution {
    /// One row per group, sorted by group key. Empty groups never appear.
    pub groups: Vec<(Vec<Value>, Row)>,
    pub scanned_rows: usize,
}

impl AggregateExecution {
    pub fn rows(&self) -> Vec<Row> {
        self.groups.iter().map(|(_, row)| row.clone()).collect()
    }
}

pub fn execute(
    database: &Database,
    query: &Query,
    params: &[Value],
    generation: u64,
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
            .evaluate(|column| row.get(column).cloned(), params)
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
    let mut referenced = Vec::new();
    query.predicate.visit_columns(&mut referenced);
    referenced.extend(query.order_by.iter().map(|v| v.column.clone()));
    referenced.extend(query.group_by.iter().cloned());
    for item in &query.projection {
        match item {
            SelectItem::Column(c) | SelectItem::CountColumn(c) | SelectItem::Sum(c) => {
                referenced.push(c.clone())
            }
            SelectItem::All | SelectItem::Count => {}
        }
    }
    for column in referenced {
        if !table.columns.contains_key(&column) {
            return Err(DatabaseError::InvalidRow(format!(
                "query references unknown column {}.{column}",
                table.name
            )));
        }
    }
    if query.is_aggregate() {
        if query
            .projection
            .iter()
            .any(|v| matches!(v, SelectItem::All))
        {
            return Err(DatabaseError::InvalidRow(
                "SELECT * cannot appear in an aggregate query".into(),
            ));
        }
        if !query.order_by.is_empty() {
            return Err(DatabaseError::InvalidRow(
                "ORDER BY is not supported for aggregate queries".into(),
            ));
        }
        if query.limit.is_some() {
            return Err(DatabaseError::InvalidRow(
                "LIMIT is not supported for aggregate queries".into(),
            ));
        }
        for item in &query.projection {
            match item {
                SelectItem::Column(column)
                    if !query.group_by.iter().any(|group| group == column) =>
                {
                    return Err(DatabaseError::InvalidRow(format!(
                        "projected column {column} must appear in GROUP BY"
                    )));
                }
                SelectItem::Sum(column) if table.columns[column].kind != ColumnType::Int => {
                    return Err(DatabaseError::InvalidRow(format!(
                        "SUM expects an integer column, {column} is {:?}",
                        table.columns[column].kind
                    )));
                }
                _ => {}
            }
        }
    }
    Ok(())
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
            _ => None,
        })
        .collect()
}

/// Accumulates one aggregate projection item while scanning a group.
#[derive(Clone, Debug)]
enum Accumulator {
    Count(u64),
    CountNonNull(u64),
    Sum(Option<i64>),
}

/// Executes an aggregate query: rows matching the predicate are folded into
/// groups keyed by the GROUP BY values, and each group yields one output row.
/// NULL amounts are skipped by SUM (and by COUNT(column)); a group whose
/// amounts are all NULL produces a NULL sum. Groups with no matching rows
/// never appear, so an emptied group disappears from the result.
pub fn execute_aggregate(
    database: &Database,
    query: &Query,
    params: &[Value],
    generation: u64,
) -> Result<AggregateExecution, DatabaseError> {
    let table = database
        .table(&query.table)
        .ok_or_else(|| DatabaseError::UnknownTable(query.table.clone()))?;
    validate_query(table, query)?;
    let aggregate_items = query
        .projection
        .iter()
        .filter(|item| item.is_aggregate())
        .collect::<Vec<_>>();
    let mut accumulators: BTreeMap<String, (Vec<Value>, Vec<Accumulator>)> = BTreeMap::new();
    let mut scanned = 0;
    for (_, row) in table.visible_rows(generation) {
        scanned += 1;
        let is_match = query
            .predicate
            .evaluate(|column| row.get(column).cloned(), params)
            .map_err(DatabaseError::InvalidRow)?;
        if !is_match {
            continue;
        }
        let values = query
            .group_by
            .iter()
            .map(|column| row.get(column).cloned().unwrap_or(Value::Null))
            .collect::<Vec<_>>();
        let entry = accumulators
            .entry(encode_values(&values))
            .or_insert_with(|| {
                (
                    values,
                    aggregate_items
                        .iter()
                        .map(|item| match item {
                            SelectItem::Count => Accumulator::Count(0),
                            SelectItem::CountColumn(_) => Accumulator::CountNonNull(0),
                            SelectItem::Sum(_) => Accumulator::Sum(None),
                            _ => unreachable!("filtered to aggregate items"),
                        })
                        .collect(),
                )
            });
        for (item, accumulator) in aggregate_items.iter().zip(entry.1.iter_mut()) {
            match (item, accumulator) {
                (SelectItem::Count, Accumulator::Count(count)) => *count += 1,
                (SelectItem::CountColumn(column), Accumulator::CountNonNull(count)) => {
                    if matches!(row.get(column), Some(value) if !matches!(value, Value::Null)) {
                        *count += 1;
                    }
                }
                (SelectItem::Sum(column), Accumulator::Sum(sum)) => match row.get(column) {
                    None | Some(Value::Null) => {}
                    Some(Value::Int(amount)) => {
                        *sum = Some(sum.unwrap_or(0).checked_add(*amount).ok_or_else(|| {
                            DatabaseError::InvalidRow(format!("SUM({column}) overflowed"))
                        })?);
                    }
                    Some(other) => {
                        return Err(DatabaseError::InvalidRow(format!(
                            "SUM({column}) expects integers, got {}",
                            other.kind()
                        )))
                    }
                },
                _ => unreachable!("accumulator matches its projection item"),
            }
        }
    }
    let mut groups = accumulators
        .into_values()
        .map(|(values, accumulators)| {
            let mut row = Row::new();
            let mut accumulators = accumulators.into_iter();
            for item in &query.projection {
                let (name, value) = match item {
                    SelectItem::Column(column) => {
                        let index = query
                            .group_by
                            .iter()
                            .position(|group| group == column)
                            .expect("validated group column");
                        (column.clone(), values[index].clone())
                    }
                    SelectItem::Count => (
                        "count".to_string(),
                        match accumulators.next() {
                            Some(Accumulator::Count(count)) => Value::Int(count as i64),
                            _ => unreachable!(),
                        },
                    ),
                    SelectItem::CountColumn(column) => (
                        format!("count_{column}"),
                        match accumulators.next() {
                            Some(Accumulator::CountNonNull(count)) => Value::Int(count as i64),
                            _ => unreachable!(),
                        },
                    ),
                    SelectItem::Sum(column) => (
                        format!("sum_{column}"),
                        match accumulators.next() {
                            Some(Accumulator::Sum(sum)) => {
                                sum.map(Value::Int).unwrap_or(Value::Null)
                            }
                            _ => unreachable!(),
                        },
                    ),
                    SelectItem::All => unreachable!("validated against SELECT *"),
                };
                row.insert(name, value);
            }
            (values, row)
        })
        .collect::<Vec<_>>();
    groups.sort_by(|a, b| compare_values(&a.0, &b.0));
    Ok(AggregateExecution {
        groups,
        scanned_rows: scanned,
    })
}
