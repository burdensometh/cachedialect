use crate::dialect::Value;
use std::cmp::Ordering;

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

    pub fn contains(&self, value: &Value) -> bool {
        if matches!(value, Value::Null) {
            return false;
        }
        if let Some(lower) = &self.lower {
            let Some(order) = value.semantic_cmp(&lower.value) else {
                return false;
            };
            if order == Ordering::Less || (order == Ordering::Equal && !lower.inclusive) {
                return false;
            }
        }
        if let Some(upper) = &self.upper {
            let Some(order) = value.semantic_cmp(&upper.value) else {
                return false;
            };
            if order == Ordering::Greater || (order == Ordering::Equal && !upper.inclusive) {
                return false;
            }
        }
        true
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IntervalSet {
    pub intervals: Vec<Interval>,
    pub complete: bool,
}

impl IntervalSet {
    pub fn candidates_for(&self, row: &std::collections::BTreeMap<String, Value>) -> bool {
        if !self.complete {
            return true;
        }
        self.intervals.iter().all(|interval| {
            row.get(&interval.column)
                .is_some_and(|v| interval.contains(v))
        })
    }
}
