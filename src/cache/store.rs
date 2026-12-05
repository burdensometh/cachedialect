use super::entry::{CacheEntry, CacheKey, CacheReceipt, CachedRows};
use super::manifest::{group_cache_key, AggregateManifest, AggregateTemplate};
use super::view::ReadView;
use crate::dependency::{classify_change, ChangeImpact, QueryEvidence, RowImage};
use crate::dialect::{compare_values, encode_values, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultPoint {
    None,
    BeforePublish,
    AfterPublish,
    BeforeInvalidation,
    AfterInvalidation,
}

impl Default for FaultPoint {
    fn default() -> Self {
        Self::None
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CacheError {
    LatePublisher { snapshot: u64, current: u64 },
    UnsafeFeed { expected: u64, observed: u64 },
    Injected(&'static str),
}

impl Display for CacheError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            CacheError::LatePublisher { snapshot, current } => write!(
                f,
                "query snapshot {snapshot} cannot publish into generation {current}"
            ),
            CacheError::UnsafeFeed { expected, observed } => {
                write!(f, "feed gap: expected {expected}, observed {observed}")
            }
            CacheError::Injected(stage) => write!(f, "injected cache failure at {stage}"),
        }
    }
}

impl std::error::Error for CacheError {}

#[derive(Clone, Debug)]
pub enum CacheLookup {
    Hit {
        rows: CachedRows,
        entry_id: u64,
        generation: u64,
    },
    Miss,
    Unsafe,
}

/// Outcome of looking up an aggregate query, whose result is composed of one
/// entry per group plus a manifest of the groups that exist.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggregateLookup {
    /// Every group had a valid entry; rows are sorted by group key.
    Hit {
        rows: Vec<RowImage>,
    },
    /// The manifest exists but these groups have no valid entry.
    Miss {
        missing_groups: Vec<Vec<Value>>,
    },
    /// No manifest exists for the query.
    Cold,
    Unsafe,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub unsafe_bypasses: u64,
    pub publishes: u64,
    pub rejected_publishes: u64,
    pub invalidations: u64,
    pub examined_candidates: u64,
    pub ignored_changes: u64,
    pub active_entries: usize,
    pub retained_generations: usize,
}

#[derive(Clone, Debug)]
pub struct CacheStore {
    entries: BTreeMap<CacheKey, Vec<CacheEntry>>,
    manifests: BTreeMap<CacheKey, AggregateManifest>,
    next_id: u64,
    generation: u64,
    feed_watermark: u64,
    feed_safe: bool,
    stats: CacheStats,
    fault: FaultPoint,
}

impl Default for CacheStore {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheStore {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            manifests: BTreeMap::new(),
            next_id: 1,
            generation: 0,
            feed_watermark: 0,
            feed_safe: true,
            stats: CacheStats::default(),
            fault: FaultPoint::None,
        }
    }

    pub fn set_fault(&mut self, fault: FaultPoint) {
        self.fault = fault;
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn feed_watermark(&self) -> u64 {
        self.feed_watermark
    }
    pub fn feed_safe(&self) -> bool {
        self.feed_safe
    }
    pub fn open_view(&self) -> ReadView {
        ReadView {
            generation: self.generation,
            feed_watermark: self.feed_watermark,
        }
    }
    pub fn entries(&self) -> impl Iterator<Item = &CacheEntry> {
        self.entries.values().flat_map(|v| v.iter())
    }

    pub fn lookup(&mut self, key: &CacheKey, view: ReadView) -> CacheLookup {
        if !self.feed_safe || view.feed_watermark > self.feed_watermark {
            self.stats.unsafe_bypasses += 1;
            return CacheLookup::Unsafe;
        }
        let found = self.entries.get(key).and_then(|entries| {
            entries.iter().rev().find(|entry| {
                entry.visible_in(view.generation) && entry.evidence.reusable_semantically()
            })
        });
        match found {
            Some(entry) => {
                self.stats.hits += 1;
                CacheLookup::Hit {
                    rows: Arc::clone(&entry.rows),
                    entry_id: entry.id,
                    generation: entry.published_generation,
                }
            }
            None => {
                self.stats.misses += 1;
                CacheLookup::Miss
            }
        }
    }

    pub fn publish(
        &mut self,
        key: CacheKey,
        rows: Vec<RowImage>,
        evidence: QueryEvidence,
        view: ReadView,
    ) -> Result<CacheReceipt, CacheError> {
        if self.fault == FaultPoint::BeforePublish {
            return Err(CacheError::Injected("before-publish"));
        }
        if view.generation != self.generation {
            self.stats.rejected_publishes += 1;
            return Err(CacheError::LatePublisher {
                snapshot: view.generation,
                current: self.generation,
            });
        }
        if !self.feed_safe {
            self.stats.rejected_publishes += 1;
            return Err(CacheError::UnsafeFeed {
                expected: self.feed_watermark + 1,
                observed: self.feed_watermark,
            });
        }
        let id = self.next_id;
        self.next_id += 1;
        let entry = CacheEntry {
            id,
            key: key.clone(),
            rows: Arc::new(rows),
            evidence,
            snapshot_generation: view.generation,
            published_generation: self.generation,
            feed_watermark: self.feed_watermark,
            invalidated_generation: None,
            invalidation_reason: None,
        };
        self.entries.entry(key.clone()).or_default().push(entry);
        self.stats.publishes += 1;
        if self.fault == FaultPoint::AfterPublish {
            return Err(CacheError::Injected("after-publish"));
        }
        Ok(CacheReceipt {
            entry_id: id,
            key_hash: key.fingerprint.hash,
            generation: self.generation,
            feed_watermark: self.feed_watermark,
        })
    }

    /// Looks up an aggregate query group by group. A full hit requires every
    /// group in the manifest (at the view's generation) to have a valid
    /// entry, so a reader never mixes an invalidated group with fresh ones.
    pub fn lookup_aggregate(&mut self, key: &CacheKey, view: ReadView) -> AggregateLookup {
        if !self.feed_safe || view.feed_watermark > self.feed_watermark {
            self.stats.unsafe_bypasses += 1;
            return AggregateLookup::Unsafe;
        }
        let groups = self
            .manifests
            .get(key)
            .and_then(|manifest| manifest.groups_at(view.generation));
        let Some(groups) = groups else {
            self.stats.misses += 1;
            return AggregateLookup::Cold;
        };
        let mut rows = Vec::new();
        let mut missing = Vec::new();
        for (encoded, values) in groups {
            let group_key = group_cache_key(key, encoded);
            let found = self.entries.get(&group_key).and_then(|entries| {
                entries.iter().rev().find(|entry| {
                    entry.visible_in(view.generation) && entry.evidence.reusable_semantically()
                })
            });
            match found.and_then(|entry| entry.rows.first()) {
                Some(row) => rows.push((values.clone(), row.clone())),
                None => missing.push(values.clone()),
            }
        }
        if missing.is_empty() {
            self.stats.hits += 1;
            rows.sort_by(|a, b| compare_values(&a.0, &b.0));
            AggregateLookup::Hit {
                rows: rows.into_iter().map(|(_, row)| row).collect(),
            }
        } else {
            self.stats.misses += 1;
            AggregateLookup::Miss {
                missing_groups: missing,
            }
        }
    }

    /// Publishes the outcome of a full aggregate execution. The manifest is
    /// synced to the executed group set first, then the missing group entries
    /// are stored; a crash between the two leaves a miss that the next query
    /// recomputes, never a false hit. Groups absent from `executed_groups`
    /// stop being visible from this generation on, so empty groups disappear.
    pub fn publish_aggregate(
        &mut self,
        key: CacheKey,
        template: AggregateTemplate,
        executed_groups: Vec<Vec<Value>>,
        entries: Vec<(Vec<Value>, RowImage, QueryEvidence)>,
        view: ReadView,
    ) -> Result<Option<CacheReceipt>, CacheError> {
        if self.fault == FaultPoint::BeforePublish {
            return Err(CacheError::Injected("before-publish"));
        }
        if view.generation != self.generation {
            self.stats.rejected_publishes += 1;
            return Err(CacheError::LatePublisher {
                snapshot: view.generation,
                current: self.generation,
            });
        }
        if !self.feed_safe {
            self.stats.rejected_publishes += 1;
            return Err(CacheError::UnsafeFeed {
                expected: self.feed_watermark + 1,
                observed: self.feed_watermark,
            });
        }
        let groups = executed_groups
            .into_iter()
            .map(|values| (encode_values(&values), values))
            .collect::<BTreeMap<_, _>>();
        match self.manifests.entry(key.clone()) {
            std::collections::btree_map::Entry::Occupied(mut slot) => {
                slot.get_mut().sync_groups(groups, view.generation);
            }
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(AggregateManifest::new(template, view.generation, groups));
            }
        }
        let mut first_receipt = None;
        for (values, row, evidence) in entries {
            let group_key = group_cache_key(&key, &encode_values(&values));
            let id = self.next_id;
            self.next_id += 1;
            let entry = CacheEntry {
                id,
                key: group_key.clone(),
                rows: Arc::new(vec![row]),
                evidence,
                snapshot_generation: view.generation,
                published_generation: self.generation,
                feed_watermark: self.feed_watermark,
                invalidated_generation: None,
                invalidation_reason: None,
            };
            self.entries
                .entry(group_key.clone())
                .or_default()
                .push(entry);
            self.stats.publishes += 1;
            if first_receipt.is_none() {
                first_receipt = Some(CacheReceipt {
                    entry_id: id,
                    key_hash: group_key.fingerprint.hash,
                    generation: self.generation,
                    feed_watermark: self.feed_watermark,
                });
            }
        }
        if self.fault == FaultPoint::AfterPublish {
            return Err(CacheError::Injected("after-publish"));
        }
        Ok(first_receipt)
    }

    pub fn apply_change(
        &mut self,
        table: &str,
        old: Option<&RowImage>,
        new: Option<&RowImage>,
        changed_columns: &BTreeSet<String>,
        generation: u64,
        sequence: u64,
    ) -> Result<Vec<(u64, ChangeImpact)>, CacheError> {
        if self.fault == FaultPoint::BeforeInvalidation {
            return Err(CacheError::Injected("before-invalidation"));
        }
        self.generation = self.generation.max(generation);
        self.feed_watermark = self.feed_watermark.max(sequence);
        let mut decisions = Vec::new();
        for entry in self
            .entries
            .values_mut()
            .flat_map(|entries| entries.iter_mut())
        {
            if entry.invalidated_generation.is_some() {
                continue;
            }
            self.stats.examined_candidates += 1;
            let impact = classify_change(&entry.evidence, table, old, new, changed_columns);
            if impact.invalidates() {
                entry.invalidated_generation = Some(generation);
                entry.invalidation_reason = Some(format!("{impact:?}"));
                self.stats.invalidations += 1;
            } else {
                self.stats.ignored_changes += 1;
            }
            decisions.push((entry.id, impact));
        }
        // A row that starts matching an aggregate query can introduce a group
        // the manifest has never seen (or one that was retired as empty). The
        // group is recorded here so the next reader knows to look for it;
        // groups whose last row left are retired lazily at publish time.
        if let Some(new_row) = new {
            for manifest in self.manifests.values_mut() {
                if manifest.table != table {
                    continue;
                }
                let matches = manifest
                    .predicate
                    .evaluate(|c| new_row.get(c).cloned(), &manifest.params)
                    .unwrap_or(false);
                if !matches {
                    continue;
                }
                let values = manifest
                    .group_columns
                    .iter()
                    .map(|c| new_row.get(c).cloned().unwrap_or(Value::Null))
                    .collect::<Vec<_>>();
                manifest.add_group(values, generation);
            }
        }
        if self.fault == FaultPoint::AfterInvalidation {
            return Err(CacheError::Injected("after-invalidation"));
        }
        Ok(decisions)
    }

    pub fn advance_generation_without_change(&mut self, generation: u64, sequence: u64) {
        self.generation = self.generation.max(generation);
        self.feed_watermark = self.feed_watermark.max(sequence);
    }

    pub fn mark_feed_gap(&mut self, expected: u64, observed: u64) -> CacheError {
        self.feed_safe = false;
        CacheError::UnsafeFeed { expected, observed }
    }

    pub fn reconcile(&mut self, database_generation: u64, feed_sequence: u64) {
        self.generation = self.generation.max(database_generation);
        self.feed_watermark = feed_sequence;
        self.feed_safe = true;
        self.manifests.clear();
        for entry in self.entries.values_mut().flat_map(|v| v.iter_mut()) {
            if entry.invalidated_generation.is_none() {
                entry.invalidated_generation = Some(database_generation);
                entry.invalidation_reason =
                    Some("feed reconciliation conservatively retired the entry".into());
                self.stats.invalidations += 1;
            }
        }
    }

    pub fn stats(&self) -> CacheStats {
        let mut value = self.stats.clone();
        value.active_entries = self
            .entries
            .values()
            .flat_map(|v| v.iter())
            .filter(|e| e.active_now(self.generation))
            .count();
        value.retained_generations = self.entries.values().map(Vec::len).sum();
        value
    }

    pub fn install_imported(&mut self, entry: CacheEntry) {
        self.next_id = self.next_id.max(entry.id + 1);
        self.generation = self.generation.max(entry.published_generation);
        self.feed_watermark = self.feed_watermark.max(entry.feed_watermark);
        self.entries
            .entry(entry.key.clone())
            .or_default()
            .push(entry);
    }

    pub fn clear_retired_before(&mut self, oldest_view: u64) -> usize {
        let mut removed = 0;
        self.entries.retain(|_, versions| {
            let before = versions.len();
            versions.retain(|entry| {
                entry
                    .invalidated_generation
                    .map(|g| g >= oldest_view)
                    .unwrap_or(true)
            });
            removed += before - versions.len();
            !versions.is_empty()
        });
        for manifest in self.manifests.values_mut() {
            manifest.prune_before(oldest_view);
        }
        removed
    }
}
