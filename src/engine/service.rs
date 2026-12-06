use super::{execute, Column, Database, DatabaseError, Row, WriteOp};
use crate::cache::{
    CacheError, CacheKey, CacheLookup, CacheReceipt, CacheStats, CacheStore, ReadView,
};
use crate::changefeed::{ApplyReport, Consumer, ConsumerError};
use crate::dependency::analyze_query;
use crate::dialect::{bound_key, fingerprint, parse_query, ParseError, Value};
use crate::receipt::{
    Receipt, ReceiptEffect, ReceiptError, ReceiptFault, ReceiptKind, ReceiptLog, ReclaimReport,
};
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
    /// Unified persistent receipt for the publication attempt, when one was
    /// opened. Its state distinguishes planned / committed-unreturned /
    /// returned.
    pub receipt: Option<Receipt>,
}

#[derive(Clone, Debug)]
pub struct TransactionOutcome {
    pub transaction_id: u64,
    pub sequence: u64,
    pub generation: u64,
    pub changes: usize,
    pub cache_report: ApplyReport,
    /// Unified receipt for the transaction invalidation.
    pub receipt: Option<Receipt>,
}

#[derive(Debug)]
pub enum ServiceError {
    Parse(ParseError),
    Database(DatabaseError),
    Cache(CacheError),
    Consumer(ConsumerError),
    Receipt(ReceiptError),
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
            Self::Receipt(e) => Display::fmt(e, f),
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
impl From<ReceiptError> for ServiceError {
    fn from(v: ReceiptError) -> Self {
        Self::Receipt(v)
    }
}

#[derive(Clone, Debug)]
pub struct CacheDialect {
    database: Database,
    cache: CacheStore,
    consumer: Consumer,
    /// Unified persistent receipt contract shared by publication,
    /// invalidation, and feed reconcile.
    receipts: ReceiptLog,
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
            receipts: ReceiptLog::new_in_memory(),
            next_transaction_id: 1,
            next_sequence: 1,
        }
    }

    /// Create a service whose receipt contract is persisted at `receipt_path`
    /// and replayed on open. The receipt journal is the durable audit trail
    /// for all three operation kinds.
    pub fn with_receipt_log(receipt_path: impl AsRef<Path>) -> Result<Self, ReceiptError> {
        Ok(Self {
            database: Database::new(),
            cache: CacheStore::new(),
            consumer: Consumer::new(1),
            receipts: ReceiptLog::open(receipt_path)?,
            next_transaction_id: 1,
            next_sequence: 1,
        })
    }

    /// Create a service whose receipt journal lives at
    /// `<dir>/receipts.log`. The directory is created if missing.
    pub fn with_receipt_dir(dir: impl AsRef<Path>) -> Result<Self, ReceiptError> {
        Self::with_receipt_log(dir.as_ref().join("receipts.log"))
    }

    /// The unified receipt contract.
    pub fn receipts(&self) -> &ReceiptLog {
        &self.receipts
    }

    /// Mutable access to the unified receipt contract (fault schedules,
    /// reclamation, direct receipt operations).
    pub fn receipts_mut(&mut self) -> &mut ReceiptLog {
        &mut self.receipts
    }

    /// Install a deterministic receipt fault schedule.
    pub fn set_receipt_fault(&mut self, fault: ReceiptFault) {
        self.receipts.set_fault(fault);
    }

    /// Reopen the persisted receipt audit without touching this service's
    /// in-memory contract. Useful for crash/reopen assertions.
    pub fn reopen_receipt_log(&self) -> Result<ReceiptLog, ReceiptError> {
        let path = self
            .receipts
            .path()
            .ok_or_else(|| ReceiptError::Invalid("service receipt log is not durable".into()))?;
        ReceiptLog::open(path)
    }

    /// Audit snapshot of the receipt contract.
    pub fn receipt_audit(&self) -> crate::receipt::ReceiptAudit {
        self.receipts.audit()
    }

    /// Reclaim receipts (and retired cache entries) that are older than the
    /// oldest relevant read view. Receipt reclamation never crosses the given
    /// view horizon and never removes unresolved receipts.
    pub fn reclaim_before_view(
        &mut self,
        oldest_view: ReadView,
    ) -> Result<ReclaimReport, ReceiptError> {
        let mut report = self.receipts.reclaim_before_view(oldest_view)?;
        report.retired_cache_entries = self.cache.clear_retired_before(oldest_view.generation);
        Ok(report)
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
        // 前置代: the coordinate frontier the invalidation starts from.
        let predecessor_generation = self.cache.generation();
        let predecessor_watermark = self.cache.feed_watermark();
        let planned = self.receipts.begin(
            ReceiptKind::Invalidation,
            predecessor_generation,
            predecessor_watermark,
        )?;
        let receipt_id = planned.id;

        let batch = self.database.apply(transaction_id, sequence, operations)?;
        self.next_transaction_id += 1;
        self.next_sequence += 1;
        let changes = batch.changes.len();
        match self.consumer.apply(&batch, &mut self.cache) {
            Ok(cache_report) => {
                // 最终水位/最终代: the batch committed at these coordinates.
                let effect = ReceiptEffect::invalidation(
                    transaction_id,
                    sequence,
                    cache_report.invalidated_entries.iter().copied(),
                );
                // Committing durably records the effect at the final coordinates.
                // An injected after-commit fault returns here with the Committed
                // record already on disk and no Returned marker.
                self.receipts
                    .commit(receipt_id, batch.generation, batch.sequence, effect)?;
                // The outcome is handed back to the caller at this boundary.
                let receipt = self.receipts.mark_returned(receipt_id)?;
                Ok(TransactionOutcome {
                    transaction_id,
                    sequence,
                    generation: batch.generation,
                    changes,
                    cache_report,
                    receipt: Some(receipt),
                })
            }
            Err(error) => {
                self.cache.mark_feed_gap(sequence, sequence + 1);
                // The invalidation never committed; its receipt remains
                // NotStarted, which the audit can distinguish.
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
                        receipt: None,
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
        let mut unified_receipt = None;
        if mode != CacheMode::Bypass && self.cache.feed_safe() {
            let table = self
                .database
                .table(&query.table)
                .expect("executor checked table");
            let evidence =
                analyze_query(&query, params, &execution.evidence_rows, &table.primary_key)
                    .map_err(|v| ServiceError::Binding(v.to_string()))?;
            // Open the unified Publish receipt at the read view's predecessor
            // coordinates before touching the cache.
            match self
                .receipts
                .begin(ReceiptKind::Publish, view.generation, view.feed_watermark)
            {
                Ok(planned) => {
                    let receipt_id = planned.id;
                    match self
                        .cache
                        .publish(key, execution.rows.clone(), evidence, view)
                    {
                        Ok(cache_receipt) => {
                            let entry_id = cache_receipt.entry_id;
                            let key_hash = cache_receipt.key_hash;
                            published = Some(cache_receipt);
                            let effect = ReceiptEffect::publish(entry_id, key_hash);
                            match self.receipts.commit_publish(
                                receipt_id,
                                self.cache.generation(),
                                self.cache.feed_watermark(),
                                effect,
                            ) {
                                Ok(committed) => {
                                    // The query outcome is the client handoff.
                                    match self.receipts.mark_returned(committed.id) {
                                        Ok(returned) => unified_receipt = Some(returned),
                                        Err(error) => {
                                            publish_rejection = Some(error.to_string());
                                            unified_receipt =
                                                self.receipts.get(receipt_id).cloned();
                                        }
                                    }
                                }
                                Err(error) => {
                                    // Stale publication / injected commit fault:
                                    // the cache guard already prevented an
                                    // overwrite in the normal ordering; report
                                    // the rejection and retain the receipt state.
                                    publish_rejection = Some(error.to_string());
                                    unified_receipt = self.receipts.get(receipt_id).cloned();
                                }
                            }
                        }
                        Err(error) => {
                            // The cache refused the publication (e.g. a stale
                            // snapshot after a newer invalidation). The receipt
                            // stays NotStarted and the rejection is reported.
                            publish_rejection = Some(error.to_string());
                            unified_receipt = self.receipts.get(receipt_id).cloned();
                        }
                    }
                }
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
            receipt: unified_receipt,
        })
    }

    /// Reconcile the feed at the current database generation and reset the
    /// consumer. The unified Reconcile receipt is recorded in the contract.
    ///
    /// This keeps the historical `()` signature so existing callers and tests
    /// keep compiling; use [`CacheDialect::reconcile_feed_tracked`] for the
    /// fallible receipt-returning form.
    pub fn reconcile_feed(&mut self) {
        let _ = self.reconcile_feed_tracked();
    }

    /// Reconcile the feed and return the acknowledged unified Reconcile receipt.
    pub fn reconcile_feed_tracked(&mut self) -> Result<Receipt, ServiceError> {
        let predecessor_generation = self.cache.generation();
        let predecessor_watermark = self.cache.feed_watermark();
        let database_generation = self.database.generation();
        let feed_sequence = self.next_sequence.saturating_sub(1);
        let planned = self.receipts.begin(
            ReceiptKind::Reconcile,
            predecessor_generation,
            predecessor_watermark,
        )?;
        let retired = self.cache.reconcile(database_generation, feed_sequence);
        let effect = ReceiptEffect::reconcile(feed_sequence, retired);
        self.receipts
            .commit(planned.id, database_generation, feed_sequence, effect)?;
        let receipt = self.receipts.mark_returned(planned.id)?;
        self.consumer = Consumer::new(self.next_sequence);
        Ok(receipt)
    }
}
