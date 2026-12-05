use super::{execute, Column, Database, DatabaseError, Row, WriteOp};
use crate::cache::{
    BackfillReport, CacheError, CacheKey, CacheLookup, CacheReceipt, CacheStats, CacheStore,
    DialectPhase, MigrationCompletion, ReadView,
};
use crate::changefeed::{ApplyReport, Consumer, ConsumerError};
use crate::dependency::analyze_query;
use crate::dialect::{bound_key, fingerprint_for, parse_query, Dialect, ParseError, Value};
use std::fmt::{Display, Formatter};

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
}

#[derive(Debug)]
pub enum ServiceError {
    Parse(ParseError),
    Database(DatabaseError),
    Cache(CacheError),
    Consumer(ConsumerError),
    Binding(String),
    Unsupported(String),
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
            Self::Unsupported(e) => write!(f, "unsupported: {e}"),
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
}

impl Default for CacheDialect {
    fn default() -> Self {
        Self::new()
    }
}

impl CacheDialect {
    pub fn new() -> Self {
        Self::with_dialect(Dialect::current())
    }

    /// Starts a service pinned to one dialect. `Dialect::V2` reproduces the
    /// frozen two-valued baseline so a store full of v2 entries can later be
    /// migrated; `Dialect::V3` is the current three-valued dialect.
    pub fn with_dialect(dialect: Dialect) -> Self {
        Self {
            database: Database::new(),
            cache: CacheStore::with_dialect(dialect),
            consumer: Consumer::new(1),
            next_transaction_id: 1,
            next_sequence: 1,
        }
    }
    pub fn database(&self) -> &Database {
        &self.database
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
    /// Opens a read view pinned to the current read dialect and registers it.
    /// Views held across a dialect migration keep their original dialect, so
    /// old readers keep reading the v2 generation with v2 semantics. Release
    /// long-held views with `end_read` so the legacy generation can retire.
    pub fn begin_read(&mut self) -> ReadView {
        let view = self.cache.open_view();
        self.cache.register_view(view);
        view
    }
    pub fn end_read(&mut self, view: ReadView) {
        self.cache.release_view(view);
    }
    pub fn dialect_phase(&self) -> DialectPhase {
        self.cache.dialect_phase()
    }

    /// Starts the v2 → v3 migration. During the migration v2 and v3 records
    /// are readable side by side: old views keep their v2 fingerprints and
    /// two-valued semantics, new reads use v3 fingerprints and three-valued
    /// logic, and row changes invalidate both generations under their own
    /// semantics.
    pub fn begin_dialect_migration(&mut self) -> Result<(), ServiceError> {
        self.cache.begin_dialect_migration()?;
        Ok(())
    }

    /// Backfills v3 twins for up to `limit` v2 entries. Each key migrates
    /// atomically and the call is idempotent, so a failure mid-backfill never
    /// leaves a half-migrated key and re-running converges.
    pub fn backfill_dialect(&mut self, limit: usize) -> Result<BackfillReport, ServiceError> {
        Ok(self.cache.backfill_dialect(limit)?)
    }

    /// Drops the v2 generation once the backfill is complete and no legacy
    /// read view still references it; otherwise reports why it defers.
    pub fn complete_dialect_migration(&mut self) -> Result<MigrationCompletion, ServiceError> {
        Ok(self.cache.complete_dialect_migration()?)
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
            }),
            Err(error) => {
                self.cache.mark_feed_gap(sequence, sequence + 1);
                Err(ServiceError::Consumer(error))
            }
        }
    }

    pub fn query(
        &mut self,
        sql: &str,
        params: &[Value],
        mode: CacheMode,
    ) -> Result<QueryOutcome, ServiceError> {
        let view = self.begin_read();
        let outcome = self.query_at(sql, params, mode, view);
        self.end_read(view);
        outcome
    }

    pub fn query_at(
        &mut self,
        sql: &str,
        params: &[Value],
        mode: CacheMode,
        view: ReadView,
    ) -> Result<QueryOutcome, ServiceError> {
        // Canonicalizing first lets a v2 view serve `IS [NOT] DISTINCT FROM
        // NULL` as plain `IS [NOT] NULL`; only a DISTINCT comparison against
        // a non-NULL value genuinely requires the v3 dialect.
        let query = parse_query(sql)?.canonicalized();
        let dialect = view.dialect;
        if dialect == Dialect::V2 && query.predicate.uses_is_distinct() {
            return Err(ServiceError::Unsupported(
                "IS DISTINCT FROM over a value requires a dialect v3 read view".into(),
            ));
        }
        let key = CacheKey {
            fingerprint: fingerprint_for(dialect, &query),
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
        let execution = execute(&self.database, &query, params, view.generation, dialect)?;
        let mut published = None;
        let mut publish_rejection = None;
        if mode != CacheMode::Bypass && self.cache.feed_safe() {
            let table = self
                .database
                .table(&query.table)
                .expect("executor checked table");
            let evidence = analyze_query(
                &query,
                params,
                &execution.evidence_rows,
                &table.primary_key,
                dialect,
            )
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
