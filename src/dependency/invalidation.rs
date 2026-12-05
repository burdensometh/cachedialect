use super::QueryEvidence;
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

/// Classify a delete that carries only the encoded primary key (`key`, in the
/// same encoding as [`crate::dialect::Value::encode`]) using the query's
/// saved evidence.
///
/// This is the saved-evidence counterpart to snapshot backfill:
/// - If the key is one of the entry's `observed_keys`, the cached result
///   contains that row identity, so the delete necessarily affects it.
/// - Otherwise the saved evidence cannot reconstruct the deleted row's
///   predicate/frontier values; the caller must invalidate conservatively
///   rather than risk a stale result.
///
/// A version-pinned snapshot old image should be preferred over this helper
/// whenever the snapshot history is still available.
pub fn classify_key_only_delete(evidence: &QueryEvidence, table: &str, key: &str) -> ChangeImpact {
    if evidence.table != table {
        return ChangeImpact::UnrelatedTable;
    }
    if !evidence.reusable_semantically() {
        return ChangeImpact::Conservative {
            reason: "legacy or incomplete dependency evidence",
        };
    }
    if evidence.observed_keys.contains(key) {
        return ChangeImpact::Invalidates {
            reason: "deleted primary key is an observed identity in saved evidence",
        };
    }
    ChangeImpact::Conservative {
        reason: "key-only delete has no version-pinned old image and saved evidence cannot prove non-impact",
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

    #[test]
    fn key_only_delete_uses_saved_observed_keys_and_falls_back_conservative() {
        let q = parse_query("select id from users where age between 18 and 30").unwrap();
        let evidence = analyze_query(&q, &[], &[row(1, 20, "a")], "id").unwrap();
        assert!(classify_key_only_delete(&evidence, "users", "i:1").invalidates());
        assert!(matches!(
            classify_key_only_delete(&evidence, "users", "i:2"),
            ChangeImpact::Conservative { .. }
        ));
        assert_eq!(
            classify_key_only_delete(&evidence, "other", "i:1"),
            ChangeImpact::UnrelatedTable
        );
    }
}
