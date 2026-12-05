use super::{execute, execute_aggregate, Column, Database, DatabaseError, Row, WriteOp};
use crate::cache::{
    AggregateLookup, AggregateTemplate, CacheError, CacheKey, CacheLookup, CacheReceipt,
    CacheStats, CacheStore, ReadView,
};
use crate::changefeed::{ApplyReport, Consumer, ConsumerError};
use crate::dependency::{analyze_aggregate_group, analyze_query};
use crate::dialect::{
    bound_key, encode_values, fingerprint, parse_query, ParseError, Query, Value,
};
use std::collections::BTreeSet;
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
        if query.is_aggregate() {
            return self.query_aggregate(&query, params, mode, view);
        }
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

    /// Serves an aggregate query from per-group cache entries. A change
    /// invalidates only the groups its rows belong to, so a hit composes the
    /// still-valid group entries; a miss re-executes fully at the view's
    /// generation and republishes only the missing groups, keeping every
    /// reader on a single consistent generation.
    fn query_aggregate(
        &mut self,
        query: &Query,
        params: &[Value],
        mode: CacheMode,
        view: ReadView,
    ) -> Result<QueryOutcome, ServiceError> {
        let key = CacheKey {
            fingerprint: fingerprint(query),
            bound: bound_key(query, params).map_err(ServiceError::Binding)?,
        };
        let mut missing_groups: Option<Vec<Vec<Value>>> = None;
        if mode != CacheMode::Bypass {
            match self.cache.lookup_aggregate(&key, view) {
                AggregateLookup::Hit { rows } => {
                    return Ok(QueryOutcome {
                        rows,
                        cache_hit: true,
                        cache_entry_id: None,
                        snapshot_generation: view.generation,
                        feed_watermark: view.feed_watermark,
                        scanned_rows: 0,
                        published: None,
                        publish_rejection: None,
                    })
                }
                AggregateLookup::Miss {
                    missing_groups: groups,
                } => {
                    if mode == CacheMode::RequireHit {
                        return Err(ServiceError::RequiredHitMiss);
                    }
                    missing_groups = Some(groups);
                }
                AggregateLookup::Cold => {
                    if mode == CacheMode::RequireHit {
                        return Err(ServiceError::RequiredHitMiss);
                    }
                    missing_groups = Some(Vec::new());
                }
                AggregateLookup::Unsafe => {
                    if mode == CacheMode::RequireHit {
                        return Err(ServiceError::RequiredHitMiss);
                    }
                }
            }
        }
        let execution = execute_aggregate(&self.database, query, params, view.generation)?;
        let mut published = None;
        let mut publish_rejection = None;
        if let Some(missing) = missing_groups {
            if self.cache.feed_safe() {
                let wanted = missing
                    .iter()
                    .map(|values| encode_values(values))
                    .collect::<BTreeSet<_>>();
                let publish_all = wanted.is_empty();
                let mut entries = Vec::new();
                for (values, row) in &execution.groups {
                    let encoded = encode_values(values);
                    if publish_all || wanted.contains(&encoded) {
                        let evidence = analyze_aggregate_group(query, params, values)
                            .map_err(|v| ServiceError::Binding(v.to_string()))?;
                        entries.push((values.clone(), row.clone(), evidence));
                    }
                }
                let template = AggregateTemplate {
                    table: query.table.clone(),
                    predicate: query.predicate.clone(),
                    params: params.to_vec(),
                    group_columns: query.group_by.clone(),
                };
                let executed_groups = execution
                    .groups
                    .iter()
                    .map(|(values, _)| values.clone())
                    .collect();
                match self
                    .cache
                    .publish_aggregate(key, template, executed_groups, entries, view)
                {
                    Ok(receipt) => published = receipt,
                    Err(error) => publish_rejection = Some(error.to_string()),
                }
            }
        }
        Ok(QueryOutcome {
            rows: execution.rows(),
            cache_hit: false,
            cache_entry_id: None,
            snapshot_generation: view.generation,
            feed_watermark: view.feed_watermark,
            scanned_rows: execution.scanned_rows,
            published,
            publish_rejection,
        })
    }
}
