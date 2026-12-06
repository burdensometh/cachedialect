use super::{
    execute, Column, Database, DatabaseError, Row, Transaction, TransactionError, WriteOp,
};
use crate::cache::{
    CacheError, CacheKey, CacheLookup, CacheReceipt, CacheStats, CacheStore, ReadView,
};
use crate::changefeed::{ApplyReport, Consumer, ConsumerError};
use crate::dependency::analyze_query;
use crate::dialect::{bound_key, fingerprint, parse_query, ParseError, Value};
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
    Transaction(TransactionError),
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
            Self::Transaction(e) => Display::fmt(e, f),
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
impl From<TransactionError> for ServiceError {
    fn from(v: TransactionError) -> Self {
        Self::Transaction(v)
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
        Self {
            database: Database::new(),
            cache: CacheStore::new(),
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
            }),
            Err(error) => {
                self.cache.mark_feed_gap(sequence, sequence + 1);
                Err(ServiceError::Consumer(error))
            }
        }
    }

    /// Begins an interactive transaction. The returned handle owns a private
    /// database snapshot and a staged overlay; the service remains fully
    /// usable (including other commits) while the handle is alive.
    pub fn begin_transaction(&self) -> Transaction {
        Transaction::new(self.database.clone(), self.cache.feed_watermark())
    }

    /// Alias for [`CacheDialect::begin_transaction`].
    pub fn begin(&self) -> Transaction {
        self.begin_transaction()
    }

    /// Alias for [`CacheDialect::begin_transaction`].
    pub fn begin_tx(&self) -> Transaction {
        self.begin_transaction()
    }

    /// Alias for [`CacheDialect::begin_transaction`].
    pub fn start_transaction(&self) -> Transaction {
        self.begin_transaction()
    }

    /// Alias for [`CacheDialect::open_transaction`].
    pub fn open_transaction(&self) -> Transaction {
        self.begin_transaction()
    }

    /// Alias for [`CacheDialect::begin_transaction`].
    pub fn new_transaction(&self) -> Transaction {
        self.begin_transaction()
    }

    /// Commits an interactive transaction: conflict-validates its read set,
    /// applies the folded net change, and delivers exactly one contiguous
    /// change-feed batch to the cache.
    pub fn commit_transaction(
        &mut self,
        tx: Transaction,
    ) -> Result<TransactionOutcome, ServiceError> {
        tx.check_conflicts(&self.database)?;
        let operations = tx.into_net_operations();
        let transaction_id = self.next_transaction_id;
        let sequence = self.next_sequence;
        let batch = self
            .database
            .apply_net(transaction_id, sequence, operations)?;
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

    /// Alias for [`CacheDialect::commit_transaction`].
    pub fn commit(&mut self, tx: Transaction) -> Result<TransactionOutcome, ServiceError> {
        self.commit_transaction(tx)
    }

    /// Rolls back an interactive transaction by discarding its handle.
    /// Staged writes never reached the database, feed or cache.
    pub fn rollback_transaction(&mut self, tx: Transaction) {
        drop(tx);
    }

    /// Alias for [`CacheDialect::rollback_transaction`].
    pub fn rollback(&mut self, tx: Transaction) {
        self.rollback_transaction(tx);
    }

    /// Runs a closure inside a transaction. A successful closure result is
    /// returned after the transaction commits; an error aborts (rolls back)
    /// the transaction and the error is propagated.
    pub fn with_transaction<F, T>(&mut self, f: F) -> Result<T, ServiceError>
    where
        F: FnOnce(&mut Transaction) -> Result<T, ServiceError>,
    {
        let mut tx = self.begin_transaction();
        match f(&mut tx) {
            Ok(value) => {
                self.commit_transaction(tx)?;
                Ok(value)
            }
            Err(error) => {
                drop(tx);
                Err(error)
            }
        }
    }

    /// Closure-style transaction entry point; see
    /// [`CacheDialect::with_transaction`].
    pub fn transaction<F, T>(&mut self, f: F) -> Result<T, ServiceError>
    where
        F: FnOnce(&mut Transaction) -> Result<T, ServiceError>,
    {
        self.with_transaction(f)
    }

    /// Alias for [`CacheDialect::with_transaction`].
    pub fn transactional<F, T>(&mut self, f: F) -> Result<T, ServiceError>
    where
        F: FnOnce(&mut Transaction) -> Result<T, ServiceError>,
    {
        self.with_transaction(f)
    }

    /// Service-style entry point for a query inside an existing transaction
    /// handle (delegates to [`Transaction::query`]).
    pub fn transaction_query(
        &mut self,
        tx: &mut Transaction,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryOutcome, ServiceError> {
        tx.query(sql, params)
    }

    /// Alias for [`CacheDialect::transaction_query`].
    pub fn tx_query(
        &mut self,
        tx: &mut Transaction,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryOutcome, ServiceError> {
        self.transaction_query(tx, sql, params)
    }

    /// Alias for [`CacheDialect::transaction_query`].
    pub fn query_transaction(
        &mut self,
        tx: &mut Transaction,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryOutcome, ServiceError> {
        self.transaction_query(tx, sql, params)
    }

    /// Alias for [`CacheDialect::transaction_query`].
    pub fn query_in_tx(
        &mut self,
        tx: &mut Transaction,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryOutcome, ServiceError> {
        self.transaction_query(tx, sql, params)
    }

    /// Mode-aware variant of [`CacheDialect::transaction_query`]. The mode is
    /// accepted for signature compatibility; transaction reads always execute
    /// against the private snapshot/overlay and never touch the shared cache.
    pub fn transaction_query_mode(
        &mut self,
        tx: &mut Transaction,
        sql: &str,
        params: &[Value],
        mode: CacheMode,
    ) -> Result<QueryOutcome, ServiceError> {
        tx.query_mode(sql, params, mode)
    }

    /// Service-style entry point for staging a write on a transaction handle
    /// (delegates to [`Transaction::write`]).
    pub fn transaction_write(&mut self, tx: &mut Transaction, operation: WriteOp) {
        tx.write(operation);
    }

    /// Alias for [`CacheDialect::transaction_write`].
    pub fn tx_write(&mut self, tx: &mut Transaction, operation: WriteOp) {
        self.transaction_write(tx, operation);
    }

    /// Alias for [`CacheDialect::transaction_write`].
    pub fn write_transaction(&mut self, tx: &mut Transaction, operation: WriteOp) {
        self.transaction_write(tx, operation);
    }

    /// Alias for [`CacheDialect::transaction_write`].
    pub fn write_in_tx(&mut self, tx: &mut Transaction, operation: WriteOp) {
        self.transaction_write(tx, operation);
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
