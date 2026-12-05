use crate::dialect::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Containment {
    /// The value is provably outside the interval.
    Outside,
    /// The value lies inside the interval.
    Within,
    /// The interval cannot decide: the value is NULL, the column is absent
    /// from the row image, or the value's type cannot be compared with the
    /// bound. Callers must treat this conservatively.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bound {
    pub value: Value,
    pub inclusive: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interval {
    pub column: String,
    pub lower: Option<Bound>,
    pub upper: Option<Bound>,
}

impl Interval {
    pub fn unbounded(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            lower: None,
            upper: None,
        }
    }

    pub fn point(column: impl Into<String>, value: Value) -> Self {
        let bound = Bound {
            value,
            inclusive: true,
        };
        Self {
            column: column.into(),
            lower: Some(bound.clone()),
            upper: Some(bound),
        }
    }

    /// Boolean containment used by legacy callers. `Unknown` is reported as
    /// `false` here; decision code that needs the distinction uses
    /// [`Interval::classify`].
    pub fn contains(&self, value: &Value) -> bool {
        self.classify(value) == Containment::Within
    }

    /// Tri-state containment. Type mismatches and NULL never prove exclusion.
    pub fn classify(&self, value: &Value) -> Containment {
        if matches!(value, Value::Null) {
            return Containment::Unknown;
        }
        if let Some(lower) = &self.lower {
            match value.semantic_cmp(&lower.value) {
                Some(Ordering::Less) => return Containment::Outside,
                Some(Ordering::Equal) if !lower.inclusive => return Containment::Outside,
                Some(_) => {}
                None => return Containment::Unknown,
            }
        }
        if let Some(upper) = &self.upper {
            match value.semantic_cmp(&upper.value) {
                Some(Ordering::Greater) => return Containment::Outside,
                Some(Ordering::Equal) if !upper.inclusive => return Containment::Outside,
                Some(_) => {}
                None => return Containment::Unknown,
            }
        }
        Containment::Within
    }

    pub fn overlaps(&self, other: &Interval) -> bool {
        if self.column != other.column {
            return false;
        }
        if let (Some(a), Some(b)) = (&self.upper, &other.lower) {
            if let Some(order) = a.value.semantic_cmp(&b.value) {
                if order == Ordering::Less
                    || (order == Ordering::Equal && !(a.inclusive && b.inclusive))
                {
                    return false;
                }
            }
        }
        if let (Some(a), Some(b)) = (&other.upper, &self.lower) {
            if let Some(order) = a.value.semantic_cmp(&b.value) {
                if order == Ordering::Less
                    || (order == Ordering::Equal && !(a.inclusive && b.inclusive))
                {
                    return false;
                }
            }
        }
        true
    }
}

/// One conjunctive branch of a predicate in disjunctive normal form. The row
/// satisfies the branch only if it satisfies every per-column interval; the
/// intervals are intentionally a relaxed (superset) representation, so
/// containment never excludes a row the real predicate could match.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct IntervalBranch {
    pub intervals: Vec<Interval>,
}

impl IntervalBranch {
    pub fn new(intervals: Vec<Interval>) -> Self {
        Self { intervals }
    }

    /// A branch matches a row when every column constraint is satisfied. Any
    /// `Unknown` column keeps the row as a candidate for this branch.
    pub fn matches(&self, row: &BTreeMap<String, Value>) -> bool {
        self.intervals.iter().all(|interval| {
            match row.get(&interval.column) {
                // A missing column is treated like NULL: never prove
                // exclusion, because the image may simply be incomplete.
                None => true,
                Some(value) => match interval.classify(value) {
                    Containment::Outside => false,
                    Containment::Within | Containment::Unknown => true,
                },
            }
        })
    }
}

/// Disjunctive interval summary of a predicate. `complete == false` means the
/// predicate contains shapes the interval language cannot express, so no
/// candidate narrowing is safe and every change must be examined.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct IntervalSet {
    pub branches: Vec<IntervalBranch>,
    pub complete: bool,
}

impl IntervalSet {
    pub fn complete(branches: Vec<IntervalBranch>) -> Self {
        Self {
            branches,
            complete: true,
        }
    }

    pub fn incomplete() -> Self {
        Self {
            branches: Vec::new(),
            complete: false,
        }
    }

    /// A change is relevant to the cached result when either row image could
    /// satisfy any DNF branch. Incomplete evidence and any undecidable column
    /// conservatively keep the change as a candidate.
    pub fn candidates_for(&self, row: &BTreeMap<String, Value>) -> bool {
        if !self.complete {
            return true;
        }
        if self.branches.is_empty() {
            // A complete but empty DNF describes the vacuously-matching
            // `TRUE` predicate: every row is relevant.
            return true;
        }
        self.branches.iter().any(|branch| branch.matches(row))
    }

    /// Change-aware variant: the change is relevant when the old image *or*
    /// the new image is a candidate, covering entry, exit, movement between
    /// branches, and in-place changes. A missing image is ignored rather than
    /// treated as a reason to prune.
    pub fn change_is_relevant(
        &self,
        old: Option<&BTreeMap<String, Value>>,
        new: Option<&BTreeMap<String, Value>>,
    ) -> bool {
        if !self.complete {
            return true;
        }
        old.is_some_and(|row| self.candidates_for(row))
            || new.is_some_and(|row| self.candidates_for(row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int_row(column: &str, value: i64) -> BTreeMap<String, Value> {
        BTreeMap::from([(column.to_string(), Value::Int(value))])
    }

    #[test]
    fn classify_distinguishes_outside_within_and_unknown() {
        let interval = Interval {
            column: "balance".into(),
            lower: Some(Bound {
                value: Value::Int(10),
                inclusive: true,
            }),
            upper: Some(Bound {
                value: Value::Int(20),
                inclusive: true,
            }),
        };
        assert_eq!(interval.classify(&Value::Int(9)), Containment::Outside);
        assert_eq!(interval.classify(&Value::Int(10)), Containment::Within);
        assert_eq!(interval.classify(&Value::Int(20)), Containment::Within);
        assert_eq!(interval.classify(&Value::Int(21)), Containment::Outside);
        // NULL and a type-incompatible value must not prove exclusion.
        assert_eq!(interval.classify(&Value::Null), Containment::Unknown);
        assert_eq!(
            interval.classify(&Value::Text("east".into())),
            Containment::Unknown
        );
    }

    #[test]
    fn exclusive_bounds_reject_endpoints() {
        let open = Interval {
            column: "x".into(),
            lower: Some(Bound {
                value: Value::Int(1),
                inclusive: false,
            }),
            upper: Some(Bound {
                value: Value::Int(9),
                inclusive: false,
            }),
        };
        assert_eq!(open.classify(&Value::Int(1)), Containment::Outside);
        assert_eq!(open.classify(&Value::Int(5)), Containment::Within);
        assert_eq!(open.classify(&Value::Int(9)), Containment::Outside);
    }

    #[test]
    fn branch_requires_every_column_and_missing_column_fails_open() {
        let branch = IntervalBranch::new(vec![
            Interval::point("region".to_string(), Value::Text("east".into())),
            Interval {
                column: "balance".into(),
                lower: Some(Bound {
                    value: Value::Int(10),
                    inclusive: true,
                }),
                upper: Some(Bound {
                    value: Value::Int(20),
                    inclusive: true,
                }),
            },
        ]);
        let mut both = BTreeMap::new();
        both.insert("region".into(), Value::Text("east".into()));
        both.insert("balance".into(), Value::Int(15));
        assert!(branch.matches(&both));

        let mut outside = both.clone();
        outside.insert("balance".into(), Value::Int(99));
        assert!(!branch.matches(&outside));

        // A row image missing one of the constrained columns is kept, not
        // pruned: the image may be partial.
        let mut partial = BTreeMap::new();
        partial.insert("region".into(), Value::Text("east".into()));
        assert!(branch.matches(&partial));
    }

    #[test]
    fn incomplete_set_keeps_every_change() {
        let set = IntervalSet::incomplete();
        let row = int_row("balance", 9_999);
        assert!(set.candidates_for(&row));
        assert!(set.change_is_relevant(None, Some(&row)));
    }

    #[test]
    fn disjunction_matches_when_any_branch_contains_row() {
        let set = IntervalSet::complete(vec![
            IntervalBranch::new(vec![Interval::point(
                "region".to_string(),
                Value::Text("east".into()),
            )]),
            IntervalBranch::new(vec![Interval {
                column: "balance".into(),
                lower: Some(Bound {
                    value: Value::Int(10),
                    inclusive: true,
                }),
                upper: Some(Bound {
                    value: Value::Int(20),
                    inclusive: true,
                }),
            }]),
        ]);
        let east = BTreeMap::from([("region".into(), Value::Text("east".into()))]);
        let west_in_range = BTreeMap::from([
            ("region".into(), Value::Text("west".into())),
            ("balance".into(), Value::Int(15)),
        ]);
        let west_out = BTreeMap::from([
            ("region".into(), Value::Text("west".into())),
            ("balance".into(), Value::Int(99)),
        ]);
        assert!(set.candidates_for(&east));
        assert!(set.candidates_for(&west_in_range));
        assert!(!set.candidates_for(&west_out));
        // A change between two outside images stays outside; either image
        // entering any branch becomes relevant again.
        assert!(!set.change_is_relevant(Some(&west_out), Some(&west_out)));
        assert!(set.change_is_relevant(Some(&west_out), Some(&east)));
    }

    #[test]
    fn change_relevance_uses_whichever_image_is_present() {
        let set = IntervalSet::complete(vec![IntervalBranch::new(vec![Interval {
            column: "balance".into(),
            lower: Some(Bound {
                value: Value::Int(10),
                inclusive: true,
            }),
            upper: Some(Bound {
                value: Value::Int(20),
                inclusive: true,
            }),
        }])]);
        let inside = int_row("balance", 15);
        let outside = int_row("balance", 99);
        // Insert (no old image): the new image alone decides.
        assert!(set.change_is_relevant(None, Some(&inside)));
        assert!(!set.change_is_relevant(None, Some(&outside)));
        // Delete (no new image): the old image alone decides.
        assert!(set.change_is_relevant(Some(&inside), None));
        assert!(!set.change_is_relevant(Some(&outside), None));
        // No images at all: the interval layer has nothing to match. The
        // conservative fail-open is the job of `interval_prunable`, which
        // requires at least one image and therefore never prunes this case.
        assert!(!set.change_is_relevant(None, None));
    }
}
