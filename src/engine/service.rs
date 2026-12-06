use super::{execute, Column, Database, DatabaseError, Row, WriteOp};
use crate::cache::{
    CacheError, CacheKey, CacheLookup, CacheReceipt, CacheStats, CacheStore, ReadView,
};
use crate::changefeed::{ApplyReport, Consumer, ConsumerError, TransactionBatch};
use crate::dependency::analyze_query;
use crate::dialect::{bound_key, fingerprint, parse_query, ParseError, Value};
use crate::subscription::{
    load_subscriptions, save_subscriptions, AsNotificationId, AsSubscriptionId, Notification,
    Subscription, SubscriptionError, SubscriptionFeedReport, SubscriptionOutcome,
    SubscriptionPersistError, SubscriptionRegistry,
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
    subscriptions: SubscriptionRegistry,
    last_batch: Option<TransactionBatch>,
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
            subscriptions: SubscriptionRegistry::new(),
            last_batch: None,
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
    /// The subscription registry owning every registered query subscription.
    pub fn subscription_registry(&self) -> &SubscriptionRegistry {
        &self.subscriptions
    }
    /// Mutable access to the subscription registry (advanced feed driving).
    pub fn subscription_registry_mut(&mut self) -> &mut SubscriptionRegistry {
        &mut self.subscriptions
    }
    /// Alias for [`CacheDialect::subscription_registry`].
    pub fn subscriptions(&self) -> &SubscriptionRegistry {
        &self.subscriptions
    }
    /// Mutable alias for [`CacheDialect::subscription_registry_mut`].
    pub fn subscriptions_mut(&mut self) -> &mut SubscriptionRegistry {
        &mut self.subscriptions
    }

    /// The initial/baseline result rows recorded for a subscription at its
    /// confirmed read watermark.
    pub fn initial_result<K: AsSubscriptionId>(
        &self,
        key: K,
    ) -> Result<Vec<Row>, SubscriptionError> {
        Ok(self.subscriptions.get(key.as_subscription_id())?.rows)
    }
    /// The most recent complete transaction batch applied through
    /// [`CacheDialect::transact`], used for redelivery/duplicate tests.
    pub fn last_batch(&self) -> Option<&TransactionBatch> {
        self.last_batch.as_ref()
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
        self.last_batch = Some(batch.clone());
        let changes = batch.changes.len();
        match self.consumer.apply(&batch, &mut self.cache) {
            Ok(cache_report) => {
                // The transaction is complete and the cache feed accepted it;
                // fan the same complete batch out to every subscription. Each
                // subscription keeps its own cursor and content comparison.
                let _subscription_report =
                    self.subscriptions.observe_all(&batch, &self.database);
                Ok(TransactionOutcome {
                    transaction_id,
                    sequence,
                    generation: batch.generation,
                    changes,
                    cache_report,
                })
            }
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

    // ------------------------------------------------------------------
    // Query subscriptions
    // ------------------------------------------------------------------

    /// Register a parameterized query subscription. The returned snapshot
    /// carries the initial result executed at the current contiguous,
    /// confirmed read watermark (`consumer.next_sequence - 1`); the feed must
    /// be safe (no unresolved gap).
    pub fn subscribe(
        &mut self,
        sql: &str,
        params: impl AsRef<[Value]>,
    ) -> Result<Subscription, SubscriptionError> {
        let params = params.as_ref();
        if !self.cache.feed_safe() {
            return Err(SubscriptionError::FeedUnsafe {
                watermark: self.cache.feed_watermark(),
            });
        }
        let query = parse_query(sql)?;
        bound_key(&query, params).map_err(SubscriptionError::Binding)?;
        let execution = execute(&self.database, &query, params, self.database.generation())?;
        let watermark = self.consumer.next_sequence().saturating_sub(1);
        self.subscriptions.register(
            sql,
            params.to_vec(),
            execution.rows,
            watermark,
            self.database.generation(),
            None,
        )
    }

    /// Register a subscription with a stable caller-chosen name. A name already
    /// owned by another subscription is rejected; registration never takes over
    /// an existing subscription's position.
    pub fn subscribe_named(
        &mut self,
        name: impl Into<String>,
        sql: &str,
        params: impl AsRef<[Value]>,
    ) -> Result<Subscription, SubscriptionError> {
        let params = params.as_ref();
        if !self.cache.feed_safe() {
            return Err(SubscriptionError::FeedUnsafe {
                watermark: self.cache.feed_watermark(),
            });
        }
        let name = name.into();
        let query = parse_query(sql)?;
        bound_key(&query, params).map_err(SubscriptionError::Binding)?;
        let execution = execute(&self.database, &query, params, self.database.generation())?;
        let watermark = self.consumer.next_sequence().saturating_sub(1);
        self.subscriptions.register(
            sql,
            params.to_vec(),
            execution.rows,
            watermark,
            self.database.generation(),
            Some(name),
        )
    }

    /// Alias for [`CacheDialect::subscribe`].
    pub fn register_subscription(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Subscription, SubscriptionError> {
        self.subscribe(sql, params)
    }

    /// Alias for [`CacheDialect::subscribe`].
    pub fn create_subscription(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Subscription, SubscriptionError> {
        self.subscribe(sql, params)
    }

    /// Alias for [`CacheDialect::subscribe`] (watch vocabulary).
    pub fn watch(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Subscription, SubscriptionError> {
        self.subscribe(sql, params)
    }

    /// Alias for [`CacheDialect::subscribe`].
    pub fn watch_query(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<Subscription, SubscriptionError> {
        self.subscribe(sql, params)
    }

    /// Snapshot of one subscription by id or handle.
    pub fn subscription<K: AsSubscriptionId>(
        &self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.subscriptions.get(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::subscription`].
    pub fn get_subscription<K: AsSubscriptionId>(
        &self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.subscriptions.get(key.as_subscription_id())
    }

    /// Look up a named subscription.
    pub fn subscription_by_name(&self, name: &str) -> Result<Subscription, SubscriptionError> {
        self.subscriptions.get_by_name(name)
    }

    /// All subscription snapshots in id order.
    pub fn list_subscriptions(&self) -> Vec<Subscription> {
        self.subscriptions.list()
    }

    pub fn subscription_count(&self) -> usize {
        self.subscriptions.len()
    }

    pub fn subscription_status<K: AsSubscriptionId>(
        &self,
        key: K,
    ) -> Result<crate::subscription::SubscriptionStatus, SubscriptionError> {
        self.subscriptions.status(key.as_subscription_id())
    }

    /// Pull the next notification for a subscription. Unacknowledged
    /// notifications are redelivered with their original identity.
    pub fn poll_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::poll_subscription`].
    pub fn poll<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::poll_subscription`].
    pub fn next_notification<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::poll_subscription`].
    pub fn next_event<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::poll_subscription`].
    pub fn recv_notification<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::poll_subscription`].
    pub fn receive_notification<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::poll_subscription`].
    pub fn pop_notification<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.poll(key.as_subscription_id())
    }

    /// Peek at the next notification without claiming it.
    pub fn peek_notification<K: AsSubscriptionId>(
        &self,
        key: K,
    ) -> Result<Option<Notification>, SubscriptionError> {
        self.subscriptions.peek(key.as_subscription_id())
    }

    /// Claim every currently queued notification for a subscription.
    pub fn drain_notifications<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Vec<Notification>, SubscriptionError> {
        self.subscriptions.drain(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::drain_notifications`].
    pub fn take_notifications<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Vec<Notification>, SubscriptionError> {
        self.subscriptions.drain(key.as_subscription_id())
    }

    /// Return and claim all pending notifications (alias for drain).
    pub fn notifications<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Vec<Notification>, SubscriptionError> {
        self.subscriptions.drain(key.as_subscription_id())
    }

    /// Snapshot of all pending notifications without claiming them.
    pub fn pending_notifications<K: AsSubscriptionId>(
        &self,
        key: K,
    ) -> Result<Vec<Notification>, SubscriptionError> {
        let subscription = self.subscriptions.get(key.as_subscription_id())?;
        Ok(subscription.events)
    }

    /// Acknowledge a notification by id or by passing the notification itself.
    pub fn acknowledge_subscription<K, N>(
        &mut self,
        key: K,
        notification: N,
    ) -> Result<(), SubscriptionError>
    where
        K: AsSubscriptionId,
        N: AsNotificationId,
    {
        self.subscriptions
            .ack(key.as_subscription_id(), notification.as_notification_id())
    }

    /// Alias for [`CacheDialect::acknowledge_subscription`].
    pub fn ack_subscription<K, N>(
        &mut self,
        key: K,
        notification: N,
    ) -> Result<(), SubscriptionError>
    where
        K: AsSubscriptionId,
        N: AsNotificationId,
    {
        self.subscriptions
            .ack(key.as_subscription_id(), notification.as_notification_id())
    }

    /// Alias for [`CacheDialect::acknowledge_subscription`].
    pub fn acknowledge<K, N>(
        &mut self,
        key: K,
        notification: N,
    ) -> Result<(), SubscriptionError>
    where
        K: AsSubscriptionId,
        N: AsNotificationId,
    {
        self.subscriptions
            .ack(key.as_subscription_id(), notification.as_notification_id())
    }

    /// Alias for [`CacheDialect::acknowledge_subscription`].
    pub fn ack<K, N>(
        &mut self,
        key: K,
        notification: N,
    ) -> Result<(), SubscriptionError>
    where
        K: AsSubscriptionId,
        N: AsNotificationId,
    {
        self.subscriptions
            .ack(key.as_subscription_id(), notification.as_notification_id())
    }

    /// Acknowledge and discard all pending notifications of a subscription.
    pub fn acknowledge_all_subscriptions<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<(), SubscriptionError> {
        self.subscriptions.ack_all(key.as_subscription_id())
    }

    /// Resume a paused subscription at its original read watermark.
    pub fn resume_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.subscriptions.resume(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::resume_subscription`].
    pub fn resume<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.subscriptions.resume(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::resume_subscription`].
    pub fn continue_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.subscriptions.resume(key.as_subscription_id())
    }

    /// Resume after filling/rebuilding the feed at an explicit confirmed
    /// watermark (sequence of the last contiguous transaction).
    pub fn resume_subscription_at<K: AsSubscriptionId>(
        &mut self,
        key: K,
        watermark: u64,
    ) -> Result<Subscription, SubscriptionError> {
        self.subscriptions
            .resume_at(key.as_subscription_id(), watermark)
    }

    /// Explicitly reset a subscription to the current database state and
    /// confirmed watermark, keeping its stable identity.
    pub fn reset_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        let id = key.as_subscription_id();
        let watermark = self.consumer.next_sequence().saturating_sub(1);
        self.subscriptions.reset(id, &self.database, watermark)
    }

    /// Alias for [`CacheDialect::reset_subscription`].
    pub fn reset<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.reset_subscription(key)
    }

    /// Alias for [`CacheDialect::reset_subscription`] (rebuild vocabulary).
    pub fn rebuild_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<Subscription, SubscriptionError> {
        self.reset_subscription(key)
    }

    /// Unregister a subscription and release its name.
    pub fn unsubscribe<K: AsSubscriptionId>(&mut self, key: K) -> Result<(), SubscriptionError> {
        self.subscriptions.remove(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::unsubscribe`].
    pub fn close_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<(), SubscriptionError> {
        self.subscriptions.remove(key.as_subscription_id())
    }

    /// Alias for [`CacheDialect::unsubscribe`].
    pub fn remove_subscription<K: AsSubscriptionId>(
        &mut self,
        key: K,
    ) -> Result<(), SubscriptionError> {
        self.subscriptions.remove(key.as_subscription_id())
    }

    /// Offer one externally supplied feed batch to a single subscription.
    /// This is the feed-driving entry point for gap/duplicate schedules and
    /// replay; ordinary [`CacheDialect::transact`] batches are fanned out
    /// automatically.
    pub fn apply_subscription_batch(
        &mut self,
        id: u64,
        batch: &TransactionBatch,
    ) -> Result<SubscriptionOutcome, SubscriptionError> {
        self.subscriptions.apply_batch(id, batch, &self.database)
    }

    /// Fan an externally supplied feed batch out to all subscriptions.
    pub fn feed_subscription_batch(
        &mut self,
        batch: &TransactionBatch,
    ) -> SubscriptionFeedReport {
        self.subscriptions.observe_all(batch, &self.database)
    }

    /// Redeliver the most recent `transact` batch to every subscription.
    /// Subscriptions that already processed it report the duplicate rule.
    pub fn redeliver_last_batch(
        &mut self,
    ) -> Result<SubscriptionFeedReport, SubscriptionError> {
        let batch = self
            .last_batch
            .clone()
            .ok_or_else(|| SubscriptionError::Invalid("no transaction has been applied yet".into()))?;
        Ok(self.subscriptions.observe_all(&batch, &self.database))
    }

    /// Persist all subscription identities, cursors, baselines and pending
    /// notifications to an atomic text file.
    pub fn save_subscriptions(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<(), SubscriptionPersistError> {
        save_subscriptions(path, &self.subscriptions)
    }

    /// Restore subscriptions previously written by
    /// [`CacheDialect::save_subscriptions`]. The database should be rebuilt to
    /// the same generation before continuing the feed.
    pub fn load_subscriptions(
        &mut self,
        path: impl AsRef<Path>,
    ) -> Result<crate::subscription::SubscriptionLoadReport, SubscriptionPersistError> {
        load_subscriptions(path, &mut self.subscriptions)
    }

    /// Alias for [`CacheDialect::save_subscriptions`].
    pub fn save_subscription_state(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<(), SubscriptionPersistError> {
        save_subscriptions(path, &self.subscriptions)
    }

    /// Alias for [`CacheDialect::load_subscriptions`].
    pub fn load_subscription_state(
        &mut self,
        path: impl AsRef<Path>,
    ) -> Result<crate::subscription::SubscriptionLoadReport, SubscriptionPersistError> {
        load_subscriptions(path, &mut self.subscriptions)
    }
}
