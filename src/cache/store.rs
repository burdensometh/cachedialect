use super::entry::{CacheEntry, CacheKey, CacheReceipt, CachedRows};
use super::view::ReadView;
use crate::dependency::{classify_change, ChangeImpact, QueryEvidence, RowImage};
use crate::dialect::{versioned_hash, Dialect, Fingerprint};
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
    DuringBackfill,
}

impl Default for FaultPoint {
    fn default() -> Self {
        Self::None
    }
}

/// Lifecycle of the store's NULL-comparison dialect. `Stable` serves exactly
/// one fingerprint version; `Migrating` serves v2 and v3 records side by side
/// while a backfill installs a v3 twin for every v2 entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DialectPhase {
    Stable { version: u8 },
    Migrating(MigrationState),
}

impl DialectPhase {
    pub fn read_dialect(&self) -> Dialect {
        let version = match self {
            DialectPhase::Stable { version } => *version,
            DialectPhase::Migrating(migration) => migration.to,
        };
        Dialect::from_version(version).unwrap_or_default()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MigrationState {
    pub from: u8,
    pub to: u8,
    migrated: BTreeSet<u64>,
}

impl MigrationState {
    /// Number of legacy entries that already have a migrated twin.
    pub fn migrated_count(&self) -> usize {
        self.migrated.len()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackfillReport {
    /// Entries whose v3 twin was installed by this call.
    pub migrated: usize,
    /// Legacy entries still lacking a v3 twin.
    pub remaining: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationCompletion {
    /// Backfill is done and no legacy read view is open; the v2 generation
    /// was dropped.
    Completed { dropped_legacy_entries: usize },
    /// The v2 generation is still required: either the backfill is incomplete
    /// or old read views still reference it.
    Deferred {
        backfill_remaining: usize,
        oldest_legacy_view: Option<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CacheError {
    LatePublisher { snapshot: u64, current: u64 },
    UnsafeFeed { expected: u64, observed: u64 },
    Migration(&'static str),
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
            CacheError::Migration(message) => write!(f, "dialect migration: {message}"),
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
    next_id: u64,
    generation: u64,
    feed_watermark: u64,
    feed_safe: bool,
    stats: CacheStats,
    fault: FaultPoint,
    dialect: DialectPhase,
    /// Open v2 read views by generation. A legacy generation may only be
    /// dropped once no view references it and the backfill has completed.
    legacy_views: BTreeMap<u64, usize>,
}

impl Default for CacheStore {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheStore {
    pub fn new() -> Self {
        Self::with_dialect(Dialect::current())
    }

    pub fn with_dialect(dialect: Dialect) -> Self {
        Self {
            entries: BTreeMap::new(),
            next_id: 1,
            generation: 0,
            feed_watermark: 0,
            feed_safe: true,
            stats: CacheStats::default(),
            fault: FaultPoint::None,
            dialect: DialectPhase::Stable {
                version: dialect.version(),
            },
            legacy_views: BTreeMap::new(),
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
    pub fn dialect_phase(&self) -> DialectPhase {
        self.dialect.clone()
    }
    pub fn open_view(&self) -> ReadView {
        ReadView {
            generation: self.generation,
            feed_watermark: self.feed_watermark,
            dialect: self.dialect.read_dialect(),
        }
    }
    pub fn entries(&self) -> impl Iterator<Item = &CacheEntry> {
        self.entries.values().flat_map(|v| v.iter())
    }

    /// Pins a read view so legacy generations stay alive while old views
    /// reference them. Only v2 views are tracked; v3 views never pin the
    /// legacy generation.
    pub fn register_view(&mut self, view: ReadView) {
        if view.dialect == Dialect::V2 {
            *self.legacy_views.entry(view.generation).or_insert(0) += 1;
        }
    }

    pub fn release_view(&mut self, view: ReadView) {
        if view.dialect != Dialect::V2 {
            return;
        }
        if let Some(count) = self.legacy_views.get_mut(&view.generation) {
            *count -= 1;
            if *count == 0 {
                self.legacy_views.remove(&view.generation);
            }
        }
    }

    pub fn oldest_legacy_view(&self) -> Option<u64> {
        self.legacy_views.keys().next().copied()
    }

    /// Starts the v2 → v3 migration. Afterwards new reads open v3 views while
    /// existing v2 views keep reading the v2 generation.
    pub fn begin_dialect_migration(&mut self) -> Result<(), CacheError> {
        match &self.dialect {
            DialectPhase::Stable { version: 2 } => {
                self.dialect = DialectPhase::Migrating(MigrationState {
                    from: 2,
                    to: 3,
                    migrated: BTreeSet::new(),
                });
                Ok(())
            }
            DialectPhase::Stable { .. } => {
                Err(CacheError::Migration("store is already at the current dialect"))
            }
            DialectPhase::Migrating(_) => {
                Err(CacheError::Migration("migration is already in progress"))
            }
        }
    }

    /// Installs a v3 twin for up to `limit` v2 entries. Each key is migrated
    /// atomically — the twin is fully built before it is inserted — and the
    /// set of migrated entry ids is recorded so a re-run after a failure
    /// skips finished keys instead of producing half-migrated duplicates.
    pub fn backfill_dialect(&mut self, limit: usize) -> Result<BackfillReport, CacheError> {
        let (from, to, done) = match &self.dialect {
            DialectPhase::Migrating(migration) => (
                migration.from,
                migration.to,
                migration.migrated.clone(),
            ),
            DialectPhase::Stable { .. } => {
                return Err(CacheError::Migration("no migration in progress"))
            }
        };
        let mut pending = self
            .entries
            .values()
            .flat_map(|versions| versions.iter())
            .filter(|entry| {
                entry.key.fingerprint.version == from && !done.contains(&entry.id)
            })
            .cloned()
            .collect::<Vec<_>>();
        pending.sort_by_key(|entry| entry.id);
        let mut migrated = 0;
        for entry in pending.into_iter().take(limit) {
            if self.fault == FaultPoint::DuringBackfill {
                return Err(CacheError::Injected("during-backfill"));
            }
            let legacy_id = entry.id;
            let twin = self.build_migrated_twin(&entry, to);
            self.entries.entry(twin.key.clone()).or_default().push(twin);
            if let DialectPhase::Migrating(migration) = &mut self.dialect {
                migration.migrated.insert(legacy_id);
            }
            migrated += 1;
        }
        Ok(BackfillReport {
            migrated,
            remaining: self.unmigrated_legacy_entries(),
        })
    }

    /// Builds the v3 twin of a v2 entry. Every v2-parseable predicate reads
    /// identically under two-valued and three-valued logic (UNKNOWN rows are
    /// excluded just like false ones), so the cached rows, bound values, and
    /// visibility window carry over unchanged; only the fingerprint version
    /// and the evidence semantics marker move to the new dialect.
    fn build_migrated_twin(&mut self, entry: &CacheEntry, to: u8) -> CacheEntry {
        let id = self.next_id;
        self.next_id += 1;
        let canonical = entry.key.fingerprint.canonical.clone();
        CacheEntry {
            id,
            key: CacheKey {
                fingerprint: Fingerprint {
                    version: to,
                    hash: versioned_hash(to, &canonical),
                    canonical,
                },
                bound: entry.key.bound.clone(),
            },
            rows: Arc::clone(&entry.rows),
            evidence: QueryEvidence {
                version: to,
                ..entry.evidence.clone()
            },
            snapshot_generation: entry.snapshot_generation,
            published_generation: entry.published_generation,
            feed_watermark: entry.feed_watermark,
            invalidated_generation: entry.invalidated_generation,
            invalidation_reason: entry.invalidation_reason.clone(),
        }
    }

    fn unmigrated_legacy_entries(&self) -> usize {
        let DialectPhase::Migrating(migration) = &self.dialect else {
            return 0;
        };
        self.entries
            .values()
            .flat_map(|versions| versions.iter())
            .filter(|entry| {
                entry.key.fingerprint.version == migration.from
                    && !migration.migrated.contains(&entry.id)
            })
            .count()
    }

    /// Drops the v2 generation once nothing references it: the backfill must
    /// be complete and no legacy read view may still be open. Until then the
    /// call defers and reports what is still pinning the old generation.
    pub fn complete_dialect_migration(&mut self) -> Result<MigrationCompletion, CacheError> {
        let (from, to) = match &self.dialect {
            DialectPhase::Migrating(migration) => (migration.from, migration.to),
            DialectPhase::Stable { .. } => {
                return Err(CacheError::Migration("no migration in progress"))
            }
        };
        let backfill_remaining = self.unmigrated_legacy_entries();
        let oldest_legacy_view = self.oldest_legacy_view();
        if backfill_remaining > 0 || oldest_legacy_view.is_some() {
            return Ok(MigrationCompletion::Deferred {
                backfill_remaining,
                oldest_legacy_view,
            });
        }
        let mut dropped_legacy_entries = 0;
        self.entries.retain(|key, versions| {
            if key.fingerprint.version == from {
                dropped_legacy_entries += versions.len();
                false
            } else {
                true
            }
        });
        self.dialect = DialectPhase::Stable { version: to };
        Ok(MigrationCompletion::Completed {
            dropped_legacy_entries,
        })
    }

    /// Which fingerprint versions may be published right now. A stable store
    /// only accepts its own dialect; during a migration both generations may
    /// be published (old views still refresh v2 entries, new reads build v3).
    fn writable_dialect(&self, fingerprint_version: u8) -> bool {
        match &self.dialect {
            DialectPhase::Stable { version } => fingerprint_version == *version,
            DialectPhase::Migrating(migration) => {
                fingerprint_version == migration.from || fingerprint_version == migration.to
            }
        }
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
        if !self.writable_dialect(key.fingerprint.version) {
            self.stats.rejected_publishes += 1;
            return Err(CacheError::Migration(
                "fingerprint dialect is not writable in the current phase",
            ));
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

    /// Drops invalidated entries no open read view can still see. Legacy (v2)
    /// entries are additionally pinned by the oldest open legacy view, so a
    /// v2 generation that old readers still reference survives the collection
    /// even when the caller's horizon has moved past it.
    pub fn clear_retired_before(&mut self, oldest_view: u64) -> usize {
        let legacy_floor = self
            .oldest_legacy_view()
            .map(|view| view.min(oldest_view))
            .unwrap_or(oldest_view);
        let mut removed = 0;
        self.entries.retain(|key, versions| {
            let floor = if key.fingerprint.version == 2 {
                legacy_floor
            } else {
                oldest_view
            };
            let before = versions.len();
            versions.retain(|entry| {
                entry
                    .invalidated_generation
                    .map(|g| g >= floor)
                    .unwrap_or(true)
            });
            removed += before - versions.len();
            !versions.is_empty()
        });
        removed
    }
}
