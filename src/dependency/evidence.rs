use super::interval::IntervalSet;
use crate::dialect::{Expr, OrderTerm, Value};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnReadSet {
    pub all_columns: bool,
    pub projected: BTreeSet<String>,
    pub predicate: BTreeSet<String>,
    pub ordering: BTreeSet<String>,
}

impl ColumnReadSet {
    pub fn reads(&self, column: &str) -> bool {
        self.all_columns
            || self.projected.contains(column)
            || self.predicate.contains(column)
            || self.ordering.contains(column)
    }

    pub fn any_changed<'a>(&self, columns: impl IntoIterator<Item = &'a String>) -> bool {
        columns.into_iter().any(|c| self.reads(c))
    }

    pub fn union(&self) -> BTreeSet<String> {
        self.projected
            .iter()
            .chain(&self.predicate)
            .chain(&self.ordering)
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopKFrontier {
    pub terms: Vec<OrderTerm>,
    pub values: Vec<Value>,
    pub limit: usize,
}

/// Evidence attached to a cached aggregate group entry. The entry holds the
/// aggregates for exactly one group key; a change invalidates it only when a
/// row enters, leaves, or changes inside that group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateGroupEvidence {
    pub group_columns: Vec<String>,
    pub group_values: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryEvidence {
    pub version: u8,
    pub table: String,
    pub predicate: Expr,
    pub params: Vec<Value>,
    pub reads: ColumnReadSet,
    pub intervals: IntervalSet,
    pub observed_keys: BTreeSet<String>,
    pub frontier: Option<TopKFrontier>,
    pub result_rows: usize,
    pub complete_for_predicate: bool,
    pub aggregate: Option<AggregateGroupEvidence>,
}

impl QueryEvidence {
    pub fn legacy(table: impl Into<String>) -> Self {
        Self {
            version: 1,
            table: table.into(),
            predicate: Expr::True,
            params: Vec::new(),
            reads: ColumnReadSet {
                all_columns: true,
                ..ColumnReadSet::default()
            },
            intervals: IntervalSet {
                intervals: Vec::new(),
                complete: false,
            },
            observed_keys: BTreeSet::new(),
            frontier: None,
            result_rows: 0,
            complete_for_predicate: false,
            aggregate: None,
        }
    }

    pub fn reusable_semantically(&self) -> bool {
        self.version >= 2 && self.complete_for_predicate
    }
}
