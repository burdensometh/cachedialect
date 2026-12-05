mod analyzer;
mod evidence;
mod interval;
mod invalidation;

pub use analyzer::{analyze_query, AnalysisError};
pub use evidence::{ColumnReadSet, QueryEvidence, TopKFrontier};
pub use interval::{Bound, Interval, IntervalSet};
pub use invalidation::{classify_change, interval_prunable, ChangeImpact, RowImage};
