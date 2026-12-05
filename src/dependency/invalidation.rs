use super::QueryEvidence;
use crate::dialect::{Dialect, Value};
use std::collections::{BTreeMap, BTreeSet};

pub type RowImage = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeImpact {
    UnrelatedTable,
    UnreadColumns,
    OutsidePredicate,
    Invalidates { reason: &'static str },
    Conservative { reason: &'static str },
}

impl ChangeImpact {
    pub fn invalidates(&self) -> bool {
        matches!(
            self,
            ChangeImpact::Invalidates { .. } | ChangeImpact::Conservative { .. }
        )
    }
}

pub fn classify_change(
    evidence: &QueryEvidence,
    table: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    changed_columns: &BTreeSet<String>,
) -> ChangeImpact {
    if evidence.table != table {
        return ChangeImpact::UnrelatedTable;
    }
    if !evidence.reusable_semantically() {
        return ChangeImpact::Conservative {
            reason: "legacy or incomplete dependency evidence",
        };
    }
    if old.is_some() && new.is_some() && !evidence.reads.any_changed(changed_columns.iter()) {
        return ChangeImpact::UnreadColumns;
    }
    if old.is_none() && new.is_none() {
        return ChangeImpact::Conservative {
            reason: "change has no row image",
        };
    }

    let old_match = old
        .map(|row| predicate_matches(evidence, row))
        .unwrap_or(false);
    let new_match = new
        .map(|row| predicate_matches(evidence, row))
        .unwrap_or(false);
    if old_match && new_match {
        return ChangeImpact::Invalidates {
            reason: "a matching row changed a read column",
        };
    }
    if old_match && !new_match {
        return ChangeImpact::Invalidates {
            reason: "a row left the predicate result",
        };
    }
    if !old_match && new_match {
        return ChangeImpact::Invalidates {
            reason: "a row entered the predicate result",
        };
    }

    if let Some(frontier) = &evidence.frontier {
        if new.is_some_and(|row| can_precede_frontier(row, frontier))
            || old.is_some_and(|row| can_precede_frontier(row, frontier))
        {
            return ChangeImpact::Invalidates {
                reason: "a changed row can cross the top-k frontier",
            };
        }
    }
    ChangeImpact::OutsidePredicate
}

/// Evaluates the evidence predicate against a row image under the dialect the
/// evidence was recorded with. v2 entries keep the frozen two-valued reading;
/// v3 entries use explicit three-valued logic where only `Tri::True` counts as
/// a match. This keeps coexisting generations each invalidated by their own
/// semantics during a migration.
fn predicate_matches(evidence: &QueryEvidence, row: &RowImage) -> bool {
    let get = |column: &str| row.get(column).cloned();
    match Dialect::from_version(evidence.version) {
        Some(Dialect::V3) => evidence
            .predicate
            .evaluate_tri(get, &evidence.params)
            .map(|tri| tri.is_true())
            .unwrap_or(false),
        _ => evidence
            .predicate
            .evaluate(get, &evidence.params)
            .unwrap_or(false),
    }
}

fn can_precede_frontier(row: &RowImage, frontier: &super::TopKFrontier) -> bool {
    for (index, term) in frontier.terms.iter().enumerate() {
        let value = row.get(&term.column).cloned().unwrap_or(Value::Null);
        let order = value.total_cmp(frontier.values.get(index).unwrap_or(&Value::Null));
        if order == std::cmp::Ordering::Equal {
            continue;
        }
        return if term.descending {
            order == std::cmp::Ordering::Greater
        } else {
            order == std::cmp::Ordering::Less
        };
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dependency::analyze_query;
    use crate::dialect::parse_query;

    fn row(id: i64, age: i64, note: &str) -> RowImage {
        BTreeMap::from([
            ("id".into(), Value::Int(id)),
            ("age".into(), Value::Int(age)),
            ("note".into(), Value::Text(note.into())),
        ])
    }

    #[test]
    fn detects_row_entering_range_but_ignores_unread_column() {
        let q = parse_query("select id from users where age between 18 and 30").unwrap();
        let evidence = analyze_query(&q, &[], &[row(1, 20, "a")], "id", Dialect::V3).unwrap();
        let old = row(2, 17, "a");
        let new = row(2, 18, "a");
        assert!(classify_change(
            &evidence,
            "users",
            Some(&old),
            Some(&new),
            &BTreeSet::from(["age".into()])
        )
        .invalidates());
        let old = row(1, 20, "a");
        let new = row(1, 20, "b");
        assert_eq!(
            classify_change(
                &evidence,
                "users",
                Some(&old),
                Some(&new),
                &BTreeSet::from(["note".into()])
            ),
            ChangeImpact::UnreadColumns
        );
    }
}
