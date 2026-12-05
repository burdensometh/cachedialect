use super::evidence::{AggregateGroupEvidence, ColumnReadSet, QueryEvidence, TopKFrontier};
use super::interval::{Bound, Interval, IntervalSet};
use crate::dialect::{CmpOp, Expr, Literal, Query, SelectItem, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnalysisError(pub String);

impl Display for AnalysisError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "dependency analysis: {}", self.0)
    }
}

impl std::error::Error for AnalysisError {}

pub fn analyze_query(
    query: &Query,
    params: &[Value],
    result_rows: &[BTreeMap<String, Value>],
    primary_key: &str,
) -> Result<QueryEvidence, AnalysisError> {
    let mut reads = ColumnReadSet::default();
    for item in &query.projection {
        match item {
            SelectItem::All => reads.all_columns = true,
            SelectItem::Column(column)
            | SelectItem::CountColumn(column)
            | SelectItem::Sum(column) => {
                reads.projected.insert(column.clone());
            }
            SelectItem::Count => {}
        }
    }
    let mut predicate_columns = Vec::new();
    query.predicate.visit_columns(&mut predicate_columns);
    reads.predicate.extend(predicate_columns);
    reads
        .ordering
        .extend(query.order_by.iter().map(|v| v.column.clone()));

    let intervals = extract_intervals(&query.predicate, params)?;
    let observed_keys = result_rows
        .iter()
        .filter_map(|row| row.get(primary_key).map(Value::encode))
        .collect::<BTreeSet<_>>();
    let frontier = if let (Some(limit), Some(last)) = (query.limit, result_rows.last()) {
        if !query.order_by.is_empty() && result_rows.len() == limit {
            Some(TopKFrontier {
                terms: query.order_by.clone(),
                values: query
                    .order_by
                    .iter()
                    .map(|t| last.get(&t.column).cloned().unwrap_or(Value::Null))
                    .collect(),
                limit,
            })
        } else {
            None
        }
    } else {
        None
    };

    Ok(QueryEvidence {
        version: 2,
        table: query.table.clone(),
        predicate: query.predicate.clone(),
        params: params.to_vec(),
        reads,
        intervals,
        observed_keys,
        frontier,
        result_rows: result_rows.len(),
        complete_for_predicate: true,
        aggregate: None,
    })
}

/// Builds the evidence for one cached aggregate group. The read set covers
/// the predicate, the group-by columns, and every aggregated column, so an
/// update that only touches other columns leaves the group entry valid.
pub fn analyze_aggregate_group(
    query: &Query,
    params: &[Value],
    group_values: &[Value],
) -> Result<QueryEvidence, AnalysisError> {
    let mut reads = ColumnReadSet::default();
    for item in &query.projection {
        match item {
            SelectItem::All => reads.all_columns = true,
            SelectItem::Column(column)
            | SelectItem::CountColumn(column)
            | SelectItem::Sum(column) => {
                reads.projected.insert(column.clone());
            }
            SelectItem::Count => {}
        }
    }
    reads.projected.extend(query.group_by.iter().cloned());
    let mut predicate_columns = Vec::new();
    query.predicate.visit_columns(&mut predicate_columns);
    reads.predicate.extend(predicate_columns);
    let intervals = extract_intervals(&query.predicate, params)?;
    Ok(QueryEvidence {
        version: 2,
        table: query.table.clone(),
        predicate: query.predicate.clone(),
        params: params.to_vec(),
        reads,
        intervals,
        observed_keys: BTreeSet::new(),
        frontier: None,
        result_rows: 1,
        complete_for_predicate: true,
        aggregate: Some(AggregateGroupEvidence {
            group_columns: query.group_by.clone(),
            group_values: group_values.to_vec(),
        }),
    })
}

fn extract_intervals(expr: &Expr, params: &[Value]) -> Result<IntervalSet, AnalysisError> {
    let mut intervals = Vec::new();
    let complete = add_intervals(expr, params, &mut intervals)?;
    Ok(IntervalSet {
        intervals,
        complete,
    })
}

fn add_intervals(
    expr: &Expr,
    params: &[Value],
    out: &mut Vec<Interval>,
) -> Result<bool, AnalysisError> {
    match expr {
        Expr::True | Expr::IsNull { .. } => Ok(matches!(expr, Expr::True)),
        Expr::Compare { column, op, value } => {
            let value = resolve(value, params)?;
            let interval = match op {
                CmpOp::Eq => Interval::point(column.clone(), value),
                CmpOp::Gt => Interval {
                    column: column.clone(),
                    lower: Some(Bound {
                        value,
                        inclusive: false,
                    }),
                    upper: None,
                },
                CmpOp::Ge => Interval {
                    column: column.clone(),
                    lower: Some(Bound {
                        value,
                        inclusive: true,
                    }),
                    upper: None,
                },
                CmpOp::Lt => Interval {
                    column: column.clone(),
                    lower: None,
                    upper: Some(Bound {
                        value,
                        inclusive: false,
                    }),
                },
                CmpOp::Le => Interval {
                    column: column.clone(),
                    lower: None,
                    upper: Some(Bound {
                        value,
                        inclusive: true,
                    }),
                },
                CmpOp::Ne => return Ok(false),
            };
            out.push(interval);
            Ok(true)
        }
        Expr::Between { column, low, high } => {
            out.push(Interval {
                column: column.clone(),
                lower: Some(Bound {
                    value: resolve(low, params)?,
                    inclusive: true,
                }),
                upper: Some(Bound {
                    value: resolve(high, params)?,
                    inclusive: true,
                }),
            });
            Ok(true)
        }
        Expr::In { column, values } => {
            if values.len() == 1 {
                out.push(Interval::point(
                    column.clone(),
                    resolve(&values[0], params)?,
                ));
                Ok(true)
            } else {
                Ok(false)
            }
        }
        Expr::And(items) => {
            let mut complete = true;
            for item in items {
                complete &= add_intervals(item, params, out)?;
            }
            merge_same_columns(out);
            Ok(complete)
        }
        Expr::Or(_) => Ok(false),
    }
}

fn resolve(value: &Literal, params: &[Value]) -> Result<Value, AnalysisError> {
    value.resolve(params).map_err(AnalysisError)
}

fn merge_same_columns(intervals: &mut Vec<Interval>) {
    let mut merged: BTreeMap<String, Interval> = BTreeMap::new();
    for interval in intervals.drain(..) {
        let target = merged
            .entry(interval.column.clone())
            .or_insert_with(|| Interval::unbounded(interval.column.clone()));
        if let Some(candidate) = interval.lower {
            target.lower = stricter_lower(target.lower.take(), candidate);
        }
        if let Some(candidate) = interval.upper {
            target.upper = stricter_upper(target.upper.take(), candidate);
        }
    }
    intervals.extend(merged.into_values());
}

fn stricter_lower(old: Option<Bound>, new: Bound) -> Option<Bound> {
    match old {
        None => Some(new),
        Some(old) => match old.value.semantic_cmp(&new.value) {
            Some(std::cmp::Ordering::Less) => Some(new),
            Some(std::cmp::Ordering::Equal) => Some(Bound {
                value: old.value,
                inclusive: old.inclusive && new.inclusive,
            }),
            _ => Some(old),
        },
    }
}

fn stricter_upper(old: Option<Bound>, new: Bound) -> Option<Bound> {
    match old {
        None => Some(new),
        Some(old) => match old.value.semantic_cmp(&new.value) {
            Some(std::cmp::Ordering::Greater) => Some(new),
            Some(std::cmp::Ordering::Equal) => Some(Bound {
                value: old.value,
                inclusive: old.inclusive && new.inclusive,
            }),
            _ => Some(old),
        },
    }
}
