//! Differential oracle for the disjunctive interval optimization.
//!
//! Every invalidation decision that the interval pre-filter short-circuits is
//! re-derived here by evaluating the complete cached predicate against the old
//! and new row images. The optimization is sound only if no pruned decision
//! could have invalidated the entry, i.e. every pruned change evaluates to
//! `false` on both images (top-k frontier entries are never pruned).
//!
//! A second, row-level check verifies the superset property of the interval
//! summary: any row the full predicate accepts must remain a candidate. This
//! catches over-tight intervals independently of the change path.

use crate::cache::CacheStore;
use crate::dependency::{interval_prunable, RowImage};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DifferentialReport {
    /// (entry, change) pairs whose table matched and were audited.
    pub decisions_checked: usize,
    /// Pairs the optimized path short-circuited as `OutsideInterval`.
    pub decisions_filtered: usize,
    /// A pruned pair whose full predicate actually matched an image, or whose
    /// evidence should have failed open. Any non-zero value is a correctness
    /// bug.
    pub prune_soundness_violations: usize,
    /// Predicate evaluations that returned an error; the optimized path must
    /// keep these as candidates, so a prune alongside an error is a violation.
    pub evaluation_errors: usize,
    /// Rows accepted by the full predicate but rejected by the interval
    /// candidate set (a non-superset interval summary).
    pub interval_superset_violations: usize,
}

impl DifferentialReport {
    pub fn sound(&self) -> bool {
        self.prune_soundness_violations == 0 && self.interval_superset_violations == 0
    }

    pub fn merge(&mut self, other: &DifferentialReport) {
        self.decisions_checked += other.decisions_checked;
        self.decisions_filtered += other.decisions_filtered;
        self.prune_soundness_violations += other.prune_soundness_violations;
        self.evaluation_errors += other.evaluation_errors;
        self.interval_superset_violations += other.interval_superset_violations;
    }
}

/// One observed row change, expressed the same way `classify_change` sees it.
#[derive(Clone, Debug)]
pub struct ObservedChange<'a> {
    pub table: &'a str,
    pub old: Option<&'a RowImage>,
    pub new: Option<&'a RowImage>,
    pub changed_columns: &'a BTreeSet<String>,
}

/// Audit every cache entry against one batch of changes using an independent
/// full-predicate reference. The cache itself is never mutated.
pub fn audit_changes(store: &CacheStore, changes: &[ObservedChange<'_>]) -> DifferentialReport {
    let mut report = DifferentialReport::default();
    for entry in store.entries() {
        let evidence = &entry.evidence;
        for change in changes {
            if change.table != evidence.table {
                continue;
            }
            report.decisions_checked += 1;
            let prunable = interval_prunable(evidence, change.old, change.new);
            if prunable {
                report.decisions_filtered += 1;
            }

            // Reference decision: evaluate the whole predicate on each image.
            let mut reference_matches = false;
            for image in [change.old, change.new].into_iter().flatten() {
                match evidence
                    .predicate
                    .evaluate(|column| image.get(column).cloned(), &evidence.params)
                {
                    Ok(matched) => reference_matches |= matched,
                    Err(_) => {
                        report.evaluation_errors += 1;
                        // An image that cannot be evaluated must fail open:
                        // pruning it would be unsound.
                        if prunable {
                            report.prune_soundness_violations += 1;
                        }
                    }
                }
            }
            if prunable && reference_matches {
                report.prune_soundness_violations += 1;
            }

            // Superset property on each available image.
            for image in [change.old, change.new].into_iter().flatten() {
                if let Ok(true) = evidence
                    .predicate
                    .evaluate(|column| image.get(column).cloned(), &evidence.params)
                {
                    if !evidence.intervals.candidates_for(image) {
                        report.interval_superset_violations += 1;
                    }
                }
            }
        }
    }
    report
}
