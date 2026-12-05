use super::QueryEvidence;
use crate::dialect::Value;
use std::collections::{BTreeMap, BTreeSet};

pub type RowImage = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeImpact {
    UnrelatedTable,
    UnreadColumns,
    /// Both row images are provably outside every disjunctive interval of the
    /// predicate, so the change cannot affect the cached result. This is the
    /// optimization path; it is never used when evidence is incomplete or a
    /// column value cannot be compared with an interval bound.
    OutsideInterval,
    OutsidePredicate,
    Invalidates {
        reason: &'static str,
    },
    Conservative {
        reason: &'static str,
    },
}

impl ChangeImpact {
    pub fn invalidates(&self) -> bool {
        matches!(
            self,
            ChangeImpact::Invalidates { .. } | ChangeImpact::Conservative { .. }
        )
    }
}

/// Single source of truth for whether the disjunctive interval pre-filter may
/// skip full predicate evaluation. It must stay conservative: only reusable
/// v2+ evidence with complete interval summaries and no top-k frontier is
/// eligible, and the change must have at least one row image.
pub fn interval_prunable(
    evidence: &QueryEvidence,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
) -> bool {
    evidence.reusable_semantically()
        && evidence.frontier.is_none()
        && (old.is_some() || new.is_some())
        && !evidence.intervals.change_is_relevant(old, new)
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

    // Disjunctive interval narrowing: skip the full predicate evaluation when
    // neither row image can satisfy any branch. Missing images, incomplete
    // evidence, NULLs and type-incomparable values all fail open (candidate).
    // Entries carrying a top-k frontier cannot be pruned here: the frontier
    // check below may invalidate a row that the predicate itself rejects.
    if interval_prunable(evidence, old, new) {
        return ChangeImpact::OutsideInterval;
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

    fn account(id: i64, region: &str, balance: i64) -> RowImage {
        BTreeMap::from([
            ("id".into(), Value::Int(id)),
            ("region".into(), Value::Text(region.into())),
            ("balance".into(), Value::Int(balance)),
        ])
    }

    fn or_evidence() -> QueryEvidence {
        let q = parse_query(
            "select id from accounts where region = 'east' or balance between 10 and 20",
        )
        .unwrap();
        analyze_query(&q, &[], &[account(1, "east", 0)], "id").unwrap()
    }

    #[test]
    fn change_outside_both_disjunctive_branches_is_filtered() {
        let evidence = or_evidence();
        // west and balance 0..10: neither branch can contain either image.
        let old = account(2, "west", 5);
        let new = account(2, "west", 6);
        assert_eq!(
            classify_change(
                &evidence,
                "accounts",
                Some(&old),
                Some(&new),
                &BTreeSet::from(["balance".into()])
            ),
            ChangeImpact::OutsideInterval
        );
    }

    #[test]
    fn row_entering_either_branch_invalidates() {
        let evidence = or_evidence();
        // Enters the balance branch from outside both branches.
        let old = account(2, "west", 9);
        let new = account(2, "west", 10);
        assert!(matches!(
            classify_change(
                &evidence,
                "accounts",
                Some(&old),
                Some(&new),
                &BTreeSet::from(["balance".into()])
            ),
            ChangeImpact::Invalidates { .. }
        ));
        // An inserted row landing inside the region branch also invalidates.
        assert!(classify_change(
            &evidence,
            "accounts",
            None,
            Some(&account(3, "east", 999)),
            &BTreeSet::from(["region".into(), "balance".into()])
        )
        .invalidates());
    }

    #[test]
    fn row_leaving_its_branch_invalidates() {
        let evidence = or_evidence();
        let old = account(2, "east", 0);
        let new = account(2, "west", 0);
        assert!(classify_change(
            &evidence,
            "accounts",
            Some(&old),
            Some(&new),
            &BTreeSet::from(["region".into()])
        )
        .invalidates());
        // Deleting a row that matched the balance branch invalidates too.
        assert!(classify_change(
            &evidence,
            "accounts",
            Some(&account(4, "west", 15)),
            None,
            &BTreeSet::from(["region".into(), "balance".into()])
        )
        .invalidates());
    }

    #[test]
    fn row_moving_between_branches_invalidates() {
        let evidence = or_evidence();
        // Old image matches only the region branch; new image matches only the
        // balance branch. Membership persists, but the result still changes,
        // so it must invalidate rather than be filtered.
        let old = account(2, "east", 0);
        let new = account(2, "west", 15);
        let impact = classify_change(
            &evidence,
            "accounts",
            Some(&old),
            Some(&new),
            &BTreeSet::from(["region".into(), "balance".into()]),
        );
        assert!(impact.invalidates());
        assert!(!matches!(impact, ChangeImpact::OutsideInterval));
    }

    #[test]
    fn insert_and_delete_outside_every_branch_are_filtered() {
        let evidence = or_evidence();
        let outside = account(5, "west", 999);
        assert_eq!(
            classify_change(
                &evidence,
                "accounts",
                None,
                Some(&outside),
                &BTreeSet::from(["region".into(), "balance".into()])
            ),
            ChangeImpact::OutsideInterval
        );
        assert_eq!(
            classify_change(
                &evidence,
                "accounts",
                Some(&outside),
                None,
                &BTreeSet::from(["region".into(), "balance".into()])
            ),
            ChangeImpact::OutsideInterval
        );
    }

    #[test]
    fn type_incompatible_value_fails_open_to_full_evaluation() {
        let evidence = or_evidence();
        // balance is text here: it cannot be compared against the integer
        // bounds, so the interval pre-filter must not prune. Full predicate
        // evaluation decides (here: genuinely outside both branches).
        let mut old = account(2, "west", 5);
        old.insert("balance".into(), Value::Text("not-a-number".into()));
        let mut new = old.clone();
        new.insert("balance".into(), Value::Text("still-not".into()));
        let impact = classify_change(
            &evidence,
            "accounts",
            Some(&old),
            Some(&new),
            &BTreeSet::from(["balance".into()]),
        );
        assert_ne!(impact, ChangeImpact::OutsideInterval);
        assert!(!impact.invalidates());
    }

    #[test]
    fn legacy_evidence_and_missing_images_stay_conservative() {
        let legacy = QueryEvidence::legacy("accounts");
        let old = account(2, "west", 5);
        let new = account(2, "west", 6);
        // Old-format evidence carries no usable intervals: never filter.
        assert!(matches!(
            classify_change(
                &legacy,
                "accounts",
                Some(&old),
                Some(&new),
                &BTreeSet::from(["balance".into()])
            ),
            ChangeImpact::Conservative { .. }
        ));
        // A change with neither image cannot be narrowed at all.
        let evidence = or_evidence();
        assert!(matches!(
            classify_change(
                &evidence,
                "accounts",
                None,
                None,
                &BTreeSet::from(["balance".into()])
            ),
            ChangeImpact::Conservative { .. }
        ));
    }
}
