use crate::dependency::{QueryEvidence, RowImage};
use crate::dialect::{DayContextKey, Fingerprint};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

pub type CachedRows = Arc<Vec<RowImage>>;

#[derive(Clone, Debug, Eq, PartialOrd, Ord)]
pub struct CacheKey {
    pub fingerprint: Fingerprint,
    pub bound: String,
    /// Business-day interpretation context. `Some` exactly when the query
    /// depends on `business_day(...)` or `current_business_day`, so identical
    /// SQL and bound values only hit when the session timezone and calendar
    /// version also match.
    pub day: Option<DayContextKey>,
}

impl PartialEq for CacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.fingerprint == other.fingerprint
            && self.bound == other.bound
            && self.day == other.day
    }
}

impl Hash for CacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.fingerprint.hash(state);
        self.bound.hash(state);
        self.day.hash(state);
    }
}

#[derive(Clone, Debug)]
pub struct CacheEntry {
    pub id: u64,
    pub key: CacheKey,
    pub rows: CachedRows,
    pub evidence: QueryEvidence,
    pub snapshot_generation: u64,
    pub published_generation: u64,
    pub feed_watermark: u64,
    pub invalidated_generation: Option<u64>,
    pub invalidation_reason: Option<String>,
}

impl CacheEntry {
    pub fn visible_in(&self, generation: u64) -> bool {
        self.published_generation <= generation
            && self
                .invalidated_generation
                .map(|v| generation < v)
                .unwrap_or(true)
    }

    pub fn active_now(&self, generation: u64) -> bool {
        self.visible_in(generation) && self.evidence.reusable_semantically()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheReceipt {
    pub entry_id: u64,
    pub key_hash: u64,
    pub generation: u64,
    pub feed_watermark: u64,
}
