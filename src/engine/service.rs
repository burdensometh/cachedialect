use super::{execute, Column, Database, DatabaseError, Row, WriteOp};
use crate::cache::{
    CacheError, CacheKey, CacheLookup, CacheReceipt, CacheStats, CacheStore, CapturedDayContext,
    ReadView,
};
use crate::changefeed::{ApplyReport, Consumer, ConsumerError};
use crate::dependency::analyze_query;
use crate::dialect::{
    bound_key, fingerprint, parse_query, BusinessDayContext, CalendarRules, ParseError, Query,
    Value, MAX_TIMEZONE_MINUTES, MIN_TIMEZONE_MINUTES,
};
use std::collections::BTreeMap;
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
    Session(String),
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
            Self::Session(e) => write!(f, "session: {e}"),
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
    session_timezone_minutes: Option<i32>,
    /// Every calendar version ever published, oldest first. Old versions are
    /// retained so read views captured before a calendar update keep their
    /// original interpretation.
    calendars: BTreeMap<u64, CalendarRules>,
    /// Logical clock (epoch seconds) driving `current_business_day`.
    now_epoch_seconds: i64,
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
            session_timezone_minutes: None,
            calendars: BTreeMap::from([(1, CalendarRules::default())]),
            now_epoch_seconds: 0,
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

    /// Set the session timezone (minutes east of UTC). Business-day queries
    /// are rejected while no session timezone is configured; the engine never
    /// falls back to a server-default timezone.
    pub fn set_session_timezone_minutes(
        &mut self,
        timezone_minutes: i32,
    ) -> Result<(), ServiceError> {
        if !(MIN_TIMEZONE_MINUTES..=MAX_TIMEZONE_MINUTES).contains(&timezone_minutes) {
            return Err(ServiceError::Session(format!(
                "timezone offset {timezone_minutes} minutes is outside \
                 {MIN_TIMEZONE_MINUTES}..={MAX_TIMEZONE_MINUTES}"
            )));
        }
        self.session_timezone_minutes = Some(timezone_minutes);
        Ok(())
    }
    pub fn clear_session_timezone(&mut self) {
        self.session_timezone_minutes = None;
    }
    pub fn session_timezone_minutes(&self) -> Option<i32> {
        self.session_timezone_minutes
    }

    /// The current calendar version.
    pub fn calendar_version(&self) -> u64 {
        *self
            .calendars
            .keys()
            .max()
            .expect("at least one calendar version")
    }
    pub fn calendar_rules(&self) -> &CalendarRules {
        &self.calendars[&self.calendar_version()]
    }
    /// Publish a new calendar version. Only results that reference the
    /// calendar (via `business_day(...)` or `current_business_day`) are
    /// affected: they re-execute under the new version, while unrelated
    /// cached results stay valid and previously opened read views keep the
    /// version they captured.
    pub fn update_calendar(
        &mut self,
        update: impl FnOnce(&mut CalendarRules),
    ) -> u64 {
        let mut next = self.calendar_rules().clone();
        update(&mut next);
        let version = self.calendar_version() + 1;
        self.calendars.insert(version, next);
        version
    }

    /// Set the logical clock used to resolve `current_business_day`.
    pub fn set_clock(&mut self, epoch_seconds: i64) {
        self.now_epoch_seconds = epoch_seconds;
    }
    pub fn advance_clock(&mut self, delta_seconds: i64) {
        self.now_epoch_seconds = self.now_epoch_seconds.saturating_add(delta_seconds);
    }
    pub fn clock(&self) -> i64 {
        self.now_epoch_seconds
    }

    pub fn begin_read(&self) -> ReadView {
        let mut view = self.cache.open_view();
        view.day = self.session_timezone_minutes.map(|timezone_minutes| {
            CapturedDayContext {
                timezone_minutes,
                calendar_version: self.calendar_version(),
                now_epoch_seconds: self.now_epoch_seconds,
            }
        });
        view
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
        let mut query = parse_query(sql)?;
        let day_context = self.day_context_for(&mut query, &view)?;
        let key = CacheKey {
            fingerprint: fingerprint(&query),
            bound: bound_key(&query, params).map_err(ServiceError::Binding)?,
            day: day_context.as_ref().map(BusinessDayContext::key),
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
        let execution = execute(
            &self.database,
            &query,
            params,
            view.generation,
            day_context.as_ref(),
        )?;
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
                day_context,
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

    /// Resolve the business-day interpretation for a query running under a
    /// read view. Returns `None` for queries that do not reference the
    /// business-day surface; such queries are independent of the session
    /// timezone, the calendar version, and the clock.
    fn day_context_for(
        &self,
        query: &mut Query,
        view: &ReadView,
    ) -> Result<Option<BusinessDayContext>, ServiceError> {
        if !query.uses_business_day() {
            return Ok(None);
        }
        let captured = view.day.ok_or_else(|| {
            ServiceError::Session(
                "business_day queries require an explicit session timezone; \
                 no server-default timezone is assumed"
                    .to_string(),
            )
        })?;
        let calendar = self
            .calendars
            .get(&captured.calendar_version)
            .ok_or_else(|| {
                ServiceError::Session(format!(
                    "calendar version {} captured by this read view is no longer available",
                    captured.calendar_version
                ))
            })?;
        let context = BusinessDayContext {
            timezone_minutes: captured.timezone_minutes,
            calendar_version: captured.calendar_version,
            calendar: calendar.clone(),
        };
        // Bind `current_business_day` to the day captured when the read view
        // opened, so a read that started before midnight keeps its original
        // interpretation while new queries adopt the new business day.
        query.resolve_current_business_day(&context.business_day_date(captured.now_epoch_seconds));
        Ok(Some(context))
    }

    pub fn reconcile_feed(&mut self) {
        self.cache.reconcile(
            self.database.generation(),
            self.next_sequence.saturating_sub(1),
        );
        self.consumer = Consumer::new(self.next_sequence);
    }
}
