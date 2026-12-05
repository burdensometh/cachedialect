use super::evidence::{ColumnReadSet, QueryEvidence, TopKFrontier};
use super::interval::{Bound, Interval, IntervalBranch, IntervalSet};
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
            SelectItem::Column(column) => {
                reads.projected.insert(column.clone());
            }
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
    })
}

/// Build the disjunctive interval summary of a predicate. Each returned
/// branch is a conjunctive set of per-column intervals that over-approximates
/// one DNF term of the predicate. If any sub-expression cannot be expressed
/// as intervals (`!=`, multi-value `IN`, `IS [NOT] NULL`) the whole summary
/// is marked incomplete so callers fall back to examining every change.
fn extract_intervals(expr: &Expr, params: &[Value]) -> Result<IntervalSet, AnalysisError> {
    let branches = dnf(expr, params)?;
    Ok(match branches {
        Some(branches) => IntervalSet::complete(branches),
        None => IntervalSet::incomplete(),
    })
}

/// Returns `Ok(None)` when the expression cannot be summarized completely.
fn dnf(expr: &Expr, params: &[Value]) -> Result<Option<Vec<IntervalBranch>>, AnalysisError> {
    match expr {
        Expr::True => Ok(Some(vec![IntervalBranch::default()])),
        // NULL tests have no interval representation; conservatively refuse.
        Expr::IsNull { .. } => Ok(None),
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
                // An open-ended exclusion can match values of every type and
                // cannot be captured as a finite interval.
                CmpOp::Ne => return Ok(None),
            };
            Ok(Some(vec![IntervalBranch::new(vec![interval])]))
        }
        Expr::Between { column, low, high } => {
            Ok(Some(vec![IntervalBranch::new(vec![Interval {
                column: column.clone(),
                lower: Some(Bound {
                    value: resolve(low, params)?,
                    inclusive: true,
                }),
                upper: Some(Bound {
                    value: resolve(high, params)?,
                    inclusive: true,
                }),
            }])]))
        }
        Expr::In { column, values } => {
            if values.len() == 1 {
                Ok(Some(vec![IntervalBranch::new(vec![Interval::point(
                    column.clone(),
                    resolve(&values[0], params)?,
                )])]))
            } else {
                // A disjoint set of points has no single convex interval;
                // representing it would require unions inside a branch.
                Ok(None)
            }
        }
        Expr::And(items) => {
            let mut combined = vec![IntervalBranch::default()];
            for item in items {
                let Some(item_branches) = dnf(item, params)? else {
                    return Ok(None);
                };
                combined = cross_product(combined, item_branches);
            }
            for branch in &mut combined {
                merge_same_columns(&mut branch.intervals);
            }
            Ok(Some(combined))
        }
        Expr::Or(items) => {
            let mut union = Vec::new();
            for item in items {
                let Some(item_branches) = dnf(item, params)? else {
                    return Ok(None);
                };
                union.extend(item_branches);
            }
            Ok(Some(union))
        }
    }
}

/// Distribute a conjunct over an existing set of DNF branches: every existing
/// branch is paired with every branch contributed by the conjunct.
fn cross_product(left: Vec<IntervalBranch>, right: Vec<IntervalBranch>) -> Vec<IntervalBranch> {
    let mut out = Vec::with_capacity(left.len() * right.len().max(1));
    for lhs in left {
        for rhs in &right {
            let mut intervals = lhs.intervals.clone();
            intervals.extend(rhs.intervals.iter().cloned());
            out.push(IntervalBranch::new(intervals));
        }
    }
    out
}

fn resolve(value: &Literal, params: &[Value]) -> Result<Value, AnalysisError> {
    value.resolve(params).map_err(AnalysisError)
}

/// Intersect the per-column intervals inside one conjunctive branch, keeping
/// the strictest bound on each side.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::parse_query;

    fn intervals_of(sql: &str) -> IntervalSet {
        let query = parse_query(sql).unwrap();
        extract_intervals(&query.predicate, &[]).unwrap()
    }

    #[test]
    fn or_predicate_produces_two_complete_branches() {
        let set = intervals_of(
            "select id from accounts where region = 'east' or balance between 10 and 20",
        );
        assert!(set.complete);
        assert_eq!(set.branches.len(), 2);
        assert_eq!(set.branches[0].intervals.len(), 1);
        assert_eq!(set.branches[1].intervals.len(), 1);
        let columns: BTreeSet<&str> = set
            .branches
            .iter()
            .flat_map(|b| b.intervals.iter().map(|i| i.column.as_str()))
            .collect();
        assert!(columns.contains("region"));
        assert!(columns.contains("balance"));
    }

    #[test]
    fn and_inside_or_stays_conjunctive_per_branch() {
        let set = intervals_of("select id from t where (a >= 1 and a <= 5) or (b > 7 and b < 9)");
        assert!(set.complete);
        assert_eq!(set.branches.len(), 2);
        // Same-column conjunction inside a branch is intersected into one
        // interval rather than emitted twice.
        assert_eq!(set.branches[0].intervals.len(), 1);
        assert_eq!(set.branches[0].intervals[0].column, "a");
        assert_eq!(set.branches[1].intervals.len(), 1);
        assert_eq!(set.branches[1].intervals[0].column, "b");
    }

    #[test]
    fn and_distributes_across_or_branches() {
        // (x = 1) AND (y = 2 OR y = 3) -> two branches, each with x and y.
        let set = intervals_of("select id from t where x = 1 and (y = 2 or y = 3)");
        assert!(set.complete);
        assert_eq!(set.branches.len(), 2);
        for branch in &set.branches {
            let columns: BTreeSet<&str> =
                branch.intervals.iter().map(|i| i.column.as_str()).collect();
            assert_eq!(columns, BTreeSet::from(["x", "y"]));
        }
    }

    #[test]
    fn unsupported_shapes_force_incomplete_summary() {
        assert!(!intervals_of("select id from t where a != 1 or b = 2").complete);
        assert!(!intervals_of("select id from t where a in (1, 2) or b = 3").complete);
        assert!(!intervals_of("select id from t where a is null or b = 4").complete);
        assert!(!intervals_of("select id from t where a is not null").complete);
    }

    #[test]
    fn plain_conjunction_still_yields_one_merged_branch() {
        let set = intervals_of(
            "select id from t where balance >= 10 and balance <= 20 and region = 'east'",
        );
        assert!(set.complete);
        assert_eq!(set.branches.len(), 1);
        let columns: BTreeSet<&str> = set.branches[0]
            .intervals
            .iter()
            .map(|i| i.column.as_str())
            .collect();
        assert_eq!(columns, BTreeSet::from(["balance", "region"]));
        let balance = set.branches[0]
            .intervals
            .iter()
            .find(|i| i.column == "balance")
            .unwrap();
        assert_eq!(balance.lower.as_ref().unwrap().value, Value::Int(10));
        assert_eq!(balance.upper.as_ref().unwrap().value, Value::Int(20));
    }

    #[test]
    fn parameterized_bounds_resolve_into_intervals() {
        let query =
            parse_query("select id from t where region = $1 or balance between $2 and $3").unwrap();
        let set = extract_intervals(
            &query.predicate,
            &[Value::Text("east".into()), Value::Int(10), Value::Int(20)],
        )
        .unwrap();
        assert!(set.complete);
        assert_eq!(set.branches.len(), 2);
    }
}
