use super::{execute, Column, Database, DatabaseError, Row, WriteOp};
use crate::cache::{
    CacheError, CacheKey, CacheLookup, CacheReceipt, CacheStats, CacheStore, ReadView,
};
use crate::changefeed::{
    enrich_key_only_deletes, load_checkpoint, save_checkpoint, ApplyReport, CheckpointError,
    Consumer, ConsumerError, DeleteEnrichment, KeyDeleteEvent, TransactionBatch,
};
use crate::dependency::analyze_query;
use crate::dialect::{bound_key, fingerprint, parse_query, ParseError, Value};
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheMode {
    Use,
    Bypass,
    RequireHit,
}

#[derive(Clone, Debug)]
pub struct QueryOutcome {
    pub rows: Vec<Row>,
    pub cache_hit: bool,
    pub cache_entry_id: Option<u64>,
    pub snapshot_generation: u64,
    pub feed_watermark: u64,
    pub scanned_rows: usize,
    pub published: Option<CacheReceipt>,
    pub publish_rejection: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TransactionOutcome {
    pub transaction_id: u64,
    pub sequence: u64,
    pub generation: u64,
    pub changes: usize,
    pub cache_report: ApplyReport,
    /// Evidence backfill summary for any key-only deletes in the batch.
    pub enrichment: DeleteEnrichment,
}

/// The first successful application of a feed batch, retained so recovery
/// replay returns the same decision summary without re-running classification
/// or advancing the feed watermark.
#[derive(Clone, Debug)]
struct AppliedFeed {
    report: ApplyReport,
    enrichment: DeleteEnrichment,
}

#[derive(Debug)]
pub enum ServiceError {
    Parse(ParseError),
    Database(DatabaseError),
    Cache(CacheError),
    Consumer(ConsumerError),
    Binding(String),
    RequiredHitMiss,
}

impl Display for ServiceError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Parse(e) => Display::fmt(e, f),
            Self::Database(e) => Display::fmt(e, f),
            Self::Cache(e) => Display::fmt(e, f),
            Self::Consumer(e) => Display::fmt(e, f),
            Self::Binding(e) => write!(f, "query binding: {e}"),
            Self::RequiredHitMiss => write!(f, "cache hit was required"),
        }
    }
}

impl std::error::Error for ServiceError {}
impl From<ParseError> for ServiceError {
    fn from(v: ParseError) -> Self {
        Self::Parse(v)
    }
}
impl From<DatabaseError> for ServiceError {
    fn from(v: DatabaseError) -> Self {
        Self::Database(v)
    }
}
impl From<CacheError> for ServiceError {
    fn from(v: CacheError) -> Self {
        Self::Cache(v)
    }
}
impl From<ConsumerError> for ServiceError {
    fn from(v: ConsumerError) -> Self {
        Self::Consumer(v)
    }
}

#[derive(Clone, Debug)]
pub struct CacheDialect {
    database: Database,
    cache: CacheStore,
    consumer: Consumer,
    next_transaction_id: u64,
    next_sequence: u64,
    /// Idempotency ledger for externally ingested feed batches, keyed by
    /// `(sequence, transaction_id)`.
    feed_history: BTreeMap<(u64, u64), AppliedFeed>,
}

impl Default for CacheDialect {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheDialect {
    pub fn new() -> Self {
        Self {
            database: Database::new(),
            cache: CacheStore::new(),
            consumer: Consumer::new(1),
            next_transaction_id: 1,
            next_sequence: 1,
            feed_history: BTreeMap::new(),
        }
    }
    pub fn database(&self) -> &Database {
        &self.database
    }
    pub fn database_mut(&mut self) -> &mut Database {
        &mut self.database
    }
    pub fn cache(&self) -> &CacheStore {
        &self.cache
    }
    pub fn cache_mut(&mut self) -> &mut CacheStore {
        &mut self.cache
    }
    pub fn consumer_mut(&mut self) -> &mut Consumer {
        &mut self.consumer
    }
    pub fn stats(&self) -> CacheStats {
        self.cache.stats()
    }
    pub fn begin_read(&self) -> ReadView {
        self.cache.open_view()
    }

    pub fn create_table(
        &mut self,
        name: impl Into<String>,
        primary_key: impl Into<String>,
        columns: Vec<Column>,
    ) -> Result<(), ServiceError> {
        self.database.create_table(name, primary_key, columns)?;
        Ok(())
    }

    pub fn transact(
        &mut self,
        operations: Vec<WriteOp>,
    ) -> Result<TransactionOutcome, ServiceError> {
        let transaction_id = self.next_transaction_id;
        let sequence = self.next_sequence;
        let batch = self.database.apply(transaction_id, sequence, operations)?;
        self.next_transaction_id += 1;
        self.next_sequence += 1;
        let changes = batch.changes.len();
        match self.consumer.apply(&batch, &mut self.cache) {
            Ok(cache_report) => Ok(TransactionOutcome {
                transaction_id,
                sequence,
                generation: batch.generation,
                changes,
                cache_report,
                enrichment: DeleteEnrichment::default(),
            }),
            Err(error) => {
                self.cache.mark_feed_gap(sequence, sequence + 1);
                Err(ServiceError::Consumer(error))
            }
        }
    }

    /// Ingest a change-feed batch produced by an external change source.
    ///
    /// Key-only deletes (`RowChange::delete_key`) are first backfilled from the
    /// database's versioned pre-commit snapshot, pinned to the delete
    /// transaction's old-read version (`batch.generation - 1`). Resolved
    /// images flow through the ordinary semantic classifier, so a delete of a
    /// row outside a query's predicate leaves that entry reusable. When the
    /// snapshot was reclaimed or the primary key was reused, the delete stays
    /// imageless and the cache invalidates conservatively.
    ///
    /// Replaying a batch with the same `(sequence, transaction_id)` returns
    /// the original decision summary marked as a duplicate without touching
    /// the cache or advancing the feed watermark again.
    pub fn apply_feed_batch(
        &mut self,
        batch: TransactionBatch,
    ) -> Result<TransactionOutcome, ServiceError> {
        let identity = (batch.sequence, batch.transaction_id);
        if let Some(applied) = self.feed_history.get(&identity) {
            let mut cache_report = applied.report.clone();
            cache_report.duplicate = true;
            return Ok(TransactionOutcome {
                transaction_id: batch.transaction_id,
                sequence: batch.sequence,
                generation: batch.generation,
                changes: batch.changes.len(),
                cache_report,
                enrichment: applied.enrichment.clone(),
            });
        }

        let mut batch = batch;
        let enrichment = enrich_key_only_deletes(&mut batch, &self.database);
        let changes = batch.changes.len();
        match self.consumer.apply(&batch, &mut self.cache) {
            Ok(cache_report) => {
                // Keep the service's write-sequence counter coherent with the
                // externally driven feed so later `transact` calls do not reuse
                // a sequence the consumer has already seen.
                self.next_sequence = self.next_sequence.max(batch.sequence + 1);
                self.next_transaction_id = self.next_transaction_id.max(batch.transaction_id + 1);
                self.feed_history.insert(
                    identity,
                    AppliedFeed {
                        report: cache_report.clone(),
                        enrichment: enrichment.clone(),
                    },
                );
                Ok(TransactionOutcome {
                    transaction_id: batch.transaction_id,
                    sequence: batch.sequence,
                    generation: batch.generation,
                    changes,
                    cache_report,
                    enrichment,
                })
            }
            Err(error) => {
                self.cache.mark_feed_gap(batch.sequence, batch.sequence + 1);
                Err(ServiceError::Consumer(error))
            }
        }
    }

    /// Convenience entry point for a single key-only delete event.
    pub fn apply_key_delete(
        &mut self,
        event: KeyDeleteEvent,
    ) -> Result<TransactionOutcome, ServiceError> {
        self.apply_feed_batch(event.to_batch())
    }

    /// Convenience entry point with raw key value and feed coordinates. The
    /// transaction id defaults to the feed sequence, which is sufficient for
    /// single-delete sources.
    pub fn apply_key_delete_value(
        &mut self,
        table: impl Into<String>,
        key: Value,
        sequence: u64,
        generation: u64,
    ) -> Result<TransactionOutcome, ServiceError> {
        self.apply_key_delete(KeyDeleteEvent::new(
            table, key, sequence, sequence, generation,
        ))
    }

    /// One-call entry point for a key-only delete arriving from a change
    /// source. Feed sequence and the delete transaction generation are
    /// derived from the current consumer/database watermarks: the snapshot pin
    /// is `database.generation()` (the old-read version before the virtual
    /// commit). This does not mutate the database; it drives cache
    /// invalidation for an event the external source already committed.
    pub fn feed_key_delete(
        &mut self,
        table: impl Into<String>,
        key: Value,
    ) -> Result<TransactionOutcome, ServiceError> {
        let sequence = self.consumer.next_sequence();
        let generation = self.database.generation() + 1;
        let transaction_id = self.next_transaction_id;
        self.apply_key_delete(KeyDeleteEvent::new(
            table,
            key,
            transaction_id,
            sequence,
            generation,
        ))
    }

    /// Recovery replay alias: [`CacheDialect::apply_feed_batch`] is already
    /// idempotent for the same batch identity.
    pub fn replay_feed_batch(
        &mut self,
        batch: TransactionBatch,
    ) -> Result<TransactionOutcome, ServiceError> {
        self.apply_feed_batch(batch)
    }

    /// Apply a batch directly to the feed consumer and cache, without
    /// key-only-delete snapshot enrichment or the service replay ledger.
    /// This is the low-level entry point for feed drivers that perform their
    /// own evidence backfill; the consumer still enforces sequence ordering
    /// and duplicate identity.
    pub fn apply_raw_batch(
        &mut self,
        batch: &TransactionBatch,
    ) -> Result<ApplyReport, ServiceError> {
        Ok(self.consumer.apply(batch, &mut self.cache)?)
    }

    /// Persist the consumer's feed watermark checkpoint.
    pub fn save_feed_checkpoint(&self, path: impl AsRef<Path>) -> Result<(), CheckpointError> {
        save_checkpoint(path, &self.consumer.checkpoint())
    }

    /// Restore the consumer watermark from a checkpoint written by
    /// [`CacheDialect::save_feed_checkpoint`] (or by
    /// [`crate::changefeed::save_checkpoint`]).
    pub fn load_feed_checkpoint(&mut self, path: impl AsRef<Path>) -> Result<(), CheckpointError> {
        let checkpoint = load_checkpoint(path)?;
        self.next_sequence = self.next_sequence.max(checkpoint.next_sequence);
        self.consumer = Consumer::from_checkpoint(&checkpoint);
        Ok(())
    }

    pub fn query(
        &mut self,
        sql: &str,
        params: &[Value],
        mode: CacheMode,
    ) -> Result<QueryOutcome, ServiceError> {
        let view = self.begin_read();
        self.query_at(sql, params, mode, view)
    }

    pub fn query_at(
        &mut self,
        sql: &str,
        params: &[Value],
        mode: CacheMode,
        view: ReadView,
    ) -> Result<QueryOutcome, ServiceError> {
        let query = parse_query(sql)?;
        let key = CacheKey {
            fingerprint: fingerprint(&query),
            bound: bound_key(&query, params).map_err(ServiceError::Binding)?,
        };
        if mode != CacheMode::Bypass {
            match self.cache.lookup(&key, view) {
                CacheLookup::Hit { rows, entry_id, .. } => {
                    return Ok(QueryOutcome {
                        rows: rows.as_ref().clone(),
                        cache_hit: true,
                        cache_entry_id: Some(entry_id),
                        snapshot_generation: view.generation,
                        feed_watermark: view.feed_watermark,
                        scanned_rows: 0,
                        published: None,
                        publish_rejection: None,
                    })
                }
                CacheLookup::Miss | CacheLookup::Unsafe if mode == CacheMode::RequireHit => {
                    return Err(ServiceError::RequiredHitMiss)
                }
                CacheLookup::Miss | CacheLookup::Unsafe => {}
            }
        }
        let execution = execute(&self.database, &query, params, view.generation)?;
        let mut published = None;
        let mut publish_rejection = None;
        if mode != CacheMode::Bypass && self.cache.feed_safe() {
            let table = self
                .database
                .table(&query.table)
                .expect("executor checked table");
            let evidence =
                analyze_query(&query, params, &execution.evidence_rows, &table.primary_key)
                    .map_err(|v| ServiceError::Binding(v.to_string()))?;
            match self
                .cache
                .publish(key, execution.rows.clone(), evidence, view)
            {
                Ok(receipt) => published = Some(receipt),
                Err(error) => publish_rejection = Some(error.to_string()),
            }
        }
        Ok(QueryOutcome {
            rows: execution.rows,
            cache_hit: false,
            cache_entry_id: None,
            snapshot_generation: view.generation,
            feed_watermark: view.feed_watermark,
            scanned_rows: execution.scanned_rows,
            published,
            publish_rejection,
        })
    }

    pub fn reconcile_feed(&mut self) {
        self.cache.reconcile(
            self.database.generation(),
            self.next_sequence.saturating_sub(1),
        );
        self.consumer = Consumer::new(self.next_sequence);
    }
}
