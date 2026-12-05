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

/// Per-side dependency facts for an inner equi-join.
///
/// `predicate` is the query predicate with column references resolved to
/// `table.column` form wherever the resolution is unambiguous.
/// `left_predicate` is that predicate with every right-table leaf replaced by
/// `TRUE`, so evaluating it against a left row tells us whether that left row
/// *could* participate in any join result. `left_candidates` holds the encoded
/// join-key values of those left rows. A right-table change is related to the
/// cached result exactly when its join-key value appears in that set, which is
/// what keeps a plan used only by an unrelated region from retiring the entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JoinDependency {
    pub left: String,
    pub right: String,
    pub left_key: String,
    pub right_key: String,
    pub left_pk: String,
    pub right_pk: String,
    pub left_reads: ColumnReadSet,
    pub right_reads: ColumnReadSet,
    pub left_candidates: BTreeSet<String>,
    pub left_predicate: Expr,
    pub predicate: Expr,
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
    pub join: Option<JoinDependency>,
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
            join: None,
        }
    }

    pub fn reusable_semantically(&self) -> bool {
        self.version >= 2 && self.complete_for_predicate
    }
}
