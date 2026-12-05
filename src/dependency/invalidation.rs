use super::{JoinDependency, QueryEvidence};
use crate::dialect::Value;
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
    if let Some(join) = &evidence.join {
        return classify_join_change(evidence, join, table, old, new, changed_columns);
    }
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
        .and_then(|row| {
            evidence
                .predicate
                .evaluate(|c| row.get(c).cloned(), &evidence.params)
                .ok()
        })
        .unwrap_or(false);
    let new_match = new
        .and_then(|row| {
            evidence
                .predicate
                .evaluate(|c| row.get(c).cloned(), &evidence.params)
                .ok()
        })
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

/// Invalidate a cached join when a row entering or leaving a table can change
/// the join output.
///
/// The two tables are asymmetrical. A left-table row is part of the result
/// whenever it satisfies the left-hand portion of the predicate and some right
/// row shares its join key, so a left change is decided by evaluating the
/// relaxed predicate on the row itself. A right-table row only matters when
/// its join key is claimed by some eligible left row, so a right change is
/// decided purely by membership of the join key in `left_candidates`. That
/// membership test is what keeps a plan referenced only by an unrelated
/// region from retiring the entry.
fn classify_join_change(
    evidence: &QueryEvidence,
    join: &JoinDependency,
    table: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    changed_columns: &BTreeSet<String>,
) -> ChangeImpact {
    if !evidence.reusable_semantically() {
        return ChangeImpact::Conservative {
            reason: "legacy or incomplete join dependency evidence",
        };
    }
    let lower = table.to_ascii_lowercase();
    if lower == join.left {
        classify_left_change(evidence, join, old, new, changed_columns)
    } else if lower == join.right {
        classify_right_change(join, old, new, changed_columns)
    } else {
        ChangeImpact::UnrelatedTable
    }
}

fn classify_left_change(
    evidence: &QueryEvidence,
    join: &JoinDependency,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    changed_columns: &BTreeSet<String>,
) -> ChangeImpact {
    if old.is_some() && new.is_some() && !join.left_reads.any_changed(changed_columns.iter()) {
        return ChangeImpact::UnreadColumns;
    }
    if old.is_none() && new.is_none() {
        return ChangeImpact::Conservative {
            reason: "left change has no row image",
        };
    }
    let old_eligible = old
        .map(|row| eligible_left(row, join, &evidence.params))
        .unwrap_or(false);
    let new_eligible = new
        .map(|row| eligible_left(row, join, &evidence.params))
        .unwrap_or(false);
    if old_eligible || new_eligible {
        return ChangeImpact::Invalidates {
            reason: "a left-table row entered or left the join result",
        };
    }
    ChangeImpact::OutsidePredicate
}

fn classify_right_change(
    join: &JoinDependency,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
    changed_columns: &BTreeSet<String>,
) -> ChangeImpact {
    if old.is_some() && new.is_some() && !join.right_reads.any_changed(changed_columns.iter()) {
        return ChangeImpact::UnreadColumns;
    }
    if old.is_none() && new.is_none() {
        return ChangeImpact::Conservative {
            reason: "right change has no row image",
        };
    }
    let key_column = strip_table(&join.right_key);
    let old_relevant = old
        .and_then(|row| join_key(row, key_column))
        .is_some_and(|key| join.left_candidates.contains(&key));
    let new_relevant = new
        .and_then(|row| join_key(row, key_column))
        .is_some_and(|key| join.left_candidates.contains(&key));
    if old_relevant || new_relevant {
        return ChangeImpact::Invalidates {
            reason: "a right-table row sharing a candidate join key changed",
        };
    }
    ChangeImpact::OutsidePredicate
}

fn eligible_left(row: &RowImage, join: &JoinDependency, params: &[Value]) -> bool {
    join.left_predicate
        .evaluate(
            |reference| {
                let bare = strip_table(reference);
                row.get(bare).cloned()
            },
            params,
        )
        .unwrap_or(false)
        && join_key(row, strip_table(&join.left_key)).is_some()
}

fn join_key(row: &RowImage, column: &str) -> Option<String> {
    match row.get(column) {
        Some(Value::Null) | None => None,
        Some(value) => Some(value.encode()),
    }
}

fn strip_table(column: &str) -> &str {
    column
        .split_once('.')
        .map(|(_, bare)| bare)
        .unwrap_or(column)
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
        let evidence = analyze_query(&q, &[], &[row(1, 20, "a")], "id").unwrap();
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
