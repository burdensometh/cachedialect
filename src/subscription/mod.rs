//! Query subscriptions with durable, stable notification identities.
//!
//! A subscriber registers a parameterized `SELECT` and immediately receives
//! the current result at a contiguous, confirmed feed watermark. Afterwards a
//! notification is produced only when a *complete* transaction changes the
//! query's actual output content:
//!
//! * updates touching only columns the query never reads leave the output
//!   byte-for-byte identical and are suppressed;
//! * redelivered / duplicate transactions are recognized by sequence and
//!   transaction identity and produce no notification;
//! * transactions whose projected output is still exactly equal are suppressed
//!   even when a read column changed;
//! * a sequence gap moves the subscription into the [`SubscriptionStatus::Paused`]
//!   state and reports [`SubscriptionError::Gap`]; the subscription keeps its
//!   original watermark and can resume from it once the feed is filled, or be
//!   explicitly reset to the current watermark;
//! * subscription ids and notification ids are monotonic, persisted, and
//!   survive reopen and acknowledgement loss; each subscription owns an
//!   independent cursor and a caller-chosen name cannot be taken over by
//!   another registration.
//!
//! The subscription path re-executes the query against the embedded database
//! after each complete batch and compares canonical `Vec<Row>` output, so its
//! notifications are grounded in actual result content rather than cache
//! invalidation hints.

mod persist;

pub use persist::{
    load_subscriptions, save_subscriptions, SubscriptionLoadReport, SubscriptionPersistError,
};

use crate::changefeed::TransactionBatch;
use crate::dialect::{parse_query, ParseError, Query, Value};
use crate::engine::{execute, Database, DatabaseError, Row};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::{Display, Formatter};
use std::path::Path;

/// Stable identity of a subscription within a [`SubscriptionRegistry`].
pub type SubscriptionId = u64;
/// Stable identity of a notification within one subscription.
pub type NotificationId = u64;

#[derive(Debug)]
pub enum SubscriptionError {
    NotFound {
        subscription: SubscriptionId,
    },
    NameTaken {
        name: String,
    },
    FeedUnsafe {
        watermark: u64,
    },
    Parse(ParseError),
    Binding(String),
    Database(DatabaseError),
    Gap {
        subscription: SubscriptionId,
        expected: u64,
        observed: u64,
    },
    DuplicateConflict {
        subscription: SubscriptionId,
        sequence: u64,
        transaction_id: u64,
    },
    UnknownNotification {
        subscription: SubscriptionId,
        notification: NotificationId,
    },
    Invalid(String),
}

impl Display for SubscriptionError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound { subscription } => {
                write!(f, "subscription {subscription} is not registered")
            }
            Self::NameTaken { name } => {
                write!(f, "subscription name {name:?} is already owned by another subscription")
            }
            Self::FeedUnsafe { watermark } => write!(
                f,
                "feed is not contiguous at watermark {watermark}; initial result cannot be confirmed"
            ),
            Self::Parse(e) => Display::fmt(e, f),
            Self::Binding(e) => write!(f, "query binding: {e}"),
            Self::Database(e) => Display::fmt(e, f),
            Self::Gap {
                subscription,
                expected,
                observed,
            } => write!(
                f,
                "subscription {subscription} paused: change feed gap expected sequence {expected}, observed {observed}"
            ),
            Self::DuplicateConflict {
                subscription,
                sequence,
                transaction_id,
            } => write!(
                f,
                "subscription {subscription}: sequence {sequence} was already processed by another transaction (got {transaction_id})"
            ),
            Self::UnknownNotification {
                subscription,
                notification,
            } => write!(
                f,
                "notification {notification} does not belong to subscription {subscription}"
            ),
            Self::Invalid(e) => write!(f, "invalid subscription state: {e}"),
        }
    }
}

impl std::error::Error for SubscriptionError {}

impl From<ParseError> for SubscriptionError {
    fn from(value: ParseError) -> Self {
        Self::Parse(value)
    }
}

impl From<DatabaseError> for SubscriptionError {
    fn from(value: DatabaseError) -> Self {
        Self::Database(value)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SubscriptionStatus {
    /// The cursor is contiguous and batches are processed.
    #[default]
    Active,
    /// A feed gap was observed; processing is suspended until resume or reset.
    Paused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GapInfo {
    /// Next sequence the subscription expected at the gap.
    pub expected: u64,
    /// Sequence that arrived instead.
    pub observed: u64,
}

/// One result-change delivery. `id` is the stable notification identity and
/// stays unchanged across redelivery, reopen and acknowledgement loss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    pub id: NotificationId,
    pub subscription_id: SubscriptionId,
    pub sequence: u64,
    pub transaction_id: u64,
    pub generation: u64,
    pub rows: Vec<Row>,
}

impl Notification {
    /// The stable notification identity (alias for [`Notification::id`]).
    pub fn identity(&self) -> NotificationId {
        self.id
    }

    /// Stable notification id (method accessor for the public field).
    pub fn id(&self) -> NotificationId {
        self.id
    }

    /// Feed sequence of the complete transaction that produced this event.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Transaction id of the producing transaction.
    pub fn transaction_id(&self) -> u64 {
        self.transaction_id
    }

    /// Database generation of the producing transaction.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The resulting projected rows.
    pub fn rows(&self) -> &[Row] {
        &self.rows
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnchangedReason {
    /// Every changed column is outside the query's read set.
    UnreadColumns,
    /// The transaction was applied but the projected output is identical.
    IdenticalOutput,
    /// The batch was a redelivery of an already processed transaction.
    DuplicateTransaction,
}

/// What happened when one batch was offered to one subscription.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SubscriptionOutcome {
    Notified(Notification),
    Unchanged {
        sequence: u64,
        reason: UnchangedReason,
    },
    Duplicate {
        sequence: u64,
        transaction_id: u64,
    },
    Paused {
        expected: u64,
        observed: u64,
    },
    Conflict {
        sequence: u64,
        transaction_id: u64,
    },
    Error {
        message: String,
    },
}

impl SubscriptionOutcome {
    pub fn is_notification(&self) -> bool {
        matches!(self, Self::Notified(_))
    }

    pub fn notification(&self) -> Option<&Notification> {
        match self {
            Self::Notified(n) => Some(n),
            _ => None,
        }
    }

    pub fn is_paused(&self) -> bool {
        matches!(self, Self::Paused { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedTick {
    pub subscription_id: SubscriptionId,
    pub outcome: SubscriptionOutcome,
}

/// Summary of fanning one batch out to every registered subscription.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionFeedReport {
    pub ticks: Vec<FeedTick>,
}

impl SubscriptionFeedReport {
    pub fn notified(&self) -> Vec<&Notification> {
        self.ticks
            .iter()
            .filter_map(|t| t.outcome.notification())
            .collect()
    }

    pub fn notified_subscriptions(&self) -> Vec<SubscriptionId> {
        self.ticks
            .iter()
            .filter(|t| t.outcome.is_notification())
            .map(|t| t.subscription_id)
            .collect()
    }

    pub fn paused_subscriptions(&self) -> Vec<SubscriptionId> {
        self.ticks
            .iter()
            .filter(|t| t.outcome.is_paused())
            .map(|t| t.subscription_id)
            .collect()
    }

    pub fn tick_for(&self, subscription: SubscriptionId) -> Option<&SubscriptionOutcome> {
        self.ticks
            .iter()
            .find(|t| t.subscription_id == subscription)
            .map(|t| &t.outcome)
    }
}

/// Snapshot of a subscription as returned to callers. This is also a handle:
/// it carries the stable id and the initial/current result at the watermark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subscription {
    pub id: SubscriptionId,
    pub name: Option<String>,
    pub sql: String,
    pub params: Vec<Value>,
    /// Last contiguous feed sequence processed (the confirmed read watermark).
    pub watermark: u64,
    pub generation: u64,
    /// Result content at `watermark`; the initial result for a fresh sub.
    pub rows: Vec<Row>,
    pub status: SubscriptionStatus,
    pub gap: Option<GapInfo>,
    pub next_notification_id: NotificationId,
    pub queued: usize,
    pub unacked: usize,
    /// All currently pending notifications in chronological delivery order
    /// (oldest inflight/unacked first, then queued).
    pub events: Vec<Notification>,
}

impl Subscription {
    pub fn id(&self) -> SubscriptionId {
        self.id
    }

    pub fn subscription_id(&self) -> SubscriptionId {
        self.id
    }

    /// Confirmed read watermark this subscription's initial result and cursor
    /// correspond to.
    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    /// Database generation of the baseline result.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Initial/current baseline result rows at the watermark.
    pub fn rows(&self) -> &[Row] {
        &self.rows
    }

    /// Alias for [`Subscription::rows`] emphasizing the initial snapshot.
    pub fn initial_rows(&self) -> &[Row] {
        &self.rows
    }

    /// Stable caller-chosen name, if any.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    pub fn is_active(&self) -> bool {
        self.status == SubscriptionStatus::Active
    }

    pub fn is_paused(&self) -> bool {
        self.status == SubscriptionStatus::Paused
    }

    pub fn pending_count(&self) -> usize {
        self.queued + self.unacked
    }

    /// Pull the next unacknowledged notification through the owning service.
    pub fn poll(
        &self,
        service: &mut crate::engine::CacheDialect,
    ) -> Result<Option<Notification>, SubscriptionError> {
        service.poll_subscription(self.id)
    }

    pub fn next_notification(
        &self,
        service: &mut crate::engine::CacheDialect,
    ) -> Result<Option<Notification>, SubscriptionError> {
        service.poll_subscription(self.id)
    }

    /// Acknowledge a notification through the owning service.
    pub fn ack(
        &self,
        service: &mut crate::engine::CacheDialect,
        notification_id: NotificationId,
    ) -> Result<(), SubscriptionError> {
        service.acknowledge_subscription(self.id, notification_id)
    }

    pub fn resume(
        &self,
        service: &mut crate::engine::CacheDialect,
    ) -> Result<Subscription, SubscriptionError> {
        service.resume_subscription(self.id)
    }

    pub fn reset(
        &self,
        service: &mut crate::engine::CacheDialect,
    ) -> Result<Subscription, SubscriptionError> {
        service.reset_subscription(self.id)
    }
}

/// Accepts a subscription id from `u64`, a [`Subscription`] snapshot or a
/// reference to either, so callers can pass handles directly.
pub trait AsSubscriptionId {
    fn as_subscription_id(&self) -> SubscriptionId;
}

impl AsSubscriptionId for u64 {
    fn as_subscription_id(&self) -> SubscriptionId {
        *self
    }
}

impl AsSubscriptionId for &u64 {
    fn as_subscription_id(&self) -> SubscriptionId {
        **self
    }
}

impl AsSubscriptionId for Subscription {
    fn as_subscription_id(&self) -> SubscriptionId {
        self.id
    }
}

impl AsSubscriptionId for &Subscription {
    fn as_subscription_id(&self) -> SubscriptionId {
        self.id
    }
}

/// Accepts a notification id from `u64`, a [`Notification`] or a reference.
pub trait AsNotificationId {
    fn as_notification_id(&self) -> NotificationId;
}

impl AsNotificationId for u64 {
    fn as_notification_id(&self) -> NotificationId {
        *self
    }
}

impl AsNotificationId for &u64 {
    fn as_notification_id(&self) -> NotificationId {
        **self
    }
}

impl AsNotificationId for Notification {
    fn as_notification_id(&self) -> NotificationId {
        self.id
    }
}

impl AsNotificationId for &Notification {
    fn as_notification_id(&self) -> NotificationId {
        self.id
    }
}

/// Mutable live state of one subscription.
#[derive(Clone, Debug)]
pub(crate) struct SubscriptionRecord {
    pub id: SubscriptionId,
    pub name: Option<String>,
    pub sql: String,
    pub params: Vec<Value>,
    pub query: Query,
    pub watermark: u64,
    pub next_sequence: u64,
    pub generation: u64,
    pub last_transaction_id: Option<u64>,
    pub baseline: Vec<Row>,
    pub status: SubscriptionStatus,
    pub gap: Option<GapInfo>,
    pub next_notification_id: NotificationId,
    /// Delivered but not yet acknowledged (redelivered with the same id).
    pub inflight: VecDeque<Notification>,
    /// Produced but not yet delivered.
    pub queue: VecDeque<Notification>,
}

/// Owns every registered subscription and its independent cursors/queues.
#[derive(Clone, Debug)]
pub struct SubscriptionRegistry {
    records: BTreeMap<SubscriptionId, SubscriptionRecord>,
    names: BTreeMap<String, SubscriptionId>,
    next_id: SubscriptionId,
}

impl Default for SubscriptionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionRegistry {
    pub fn new() -> Self {
        Self {
            records: BTreeMap::new(),
            names: BTreeMap::new(),
            next_id: 1,
        }
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn next_id(&self) -> SubscriptionId {
        self.next_id
    }

    pub fn ids(&self) -> Vec<SubscriptionId> {
        self.records.keys().copied().collect()
    }

    pub fn name_owner(&self, name: &str) -> Option<SubscriptionId> {
        self.names.get(&name.to_ascii_lowercase()).copied()
    }

    /// Register a query whose initial result has already been executed at the
    /// confirmed watermark.
    pub fn register(
        &mut self,
        sql: &str,
        params: Vec<Value>,
        initial_rows: Vec<Row>,
        watermark: u64,
        generation: u64,
        name: Option<String>,
    ) -> Result<Subscription, SubscriptionError> {
        let query = parse_query(sql)?;
        if let Some(name) = &name {
            let key = name.to_ascii_lowercase();
            if self.names.contains_key(&key) {
                return Err(SubscriptionError::NameTaken {
                    name: name.clone(),
                });
            }
        }
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let record = SubscriptionRecord {
            id,
            name: name.clone(),
            sql: sql.to_string(),
            params,
            query,
            watermark,
            next_sequence: watermark + 1,
            generation,
            last_transaction_id: None,
            baseline: initial_rows,
            status: SubscriptionStatus::Active,
            gap: None,
            next_notification_id: 1,
            inflight: VecDeque::new(),
            queue: VecDeque::new(),
        };
        self.records.insert(id, record);
        if let Some(name) = name {
            self.names.insert(name.to_ascii_lowercase(), id);
        }
        self.get(id)
    }

    /// Parse and execute a registration directly against a database at its
    /// current generation; the watermark is supplied by the caller's feed.
    pub fn register_sql(
        &mut self,
        sql: &str,
        params: &[Value],
        database: &Database,
        watermark: u64,
        name: Option<String>,
    ) -> Result<Subscription, SubscriptionError> {
        let query = parse_query(sql)?;
        let execution = execute(database, &query, params, database.generation())?;
        self.register(
            sql,
            params.to_vec(),
            execution.rows,
            watermark,
            database.generation(),
            name,
        )
    }

    pub fn get(&self, id: SubscriptionId) -> Result<Subscription, SubscriptionError> {
        self.records
            .get(&id)
            .map(snapshot_record)
            .ok_or(SubscriptionError::NotFound {
                subscription: id,
            })
    }

    pub fn get_by_name(&self, name: &str) -> Result<Subscription, SubscriptionError> {
        let id = self.name_owner(name).ok_or_else(|| SubscriptionError::NotFound {
            subscription: 0,
        })?;
        self.get(id)
    }

    pub fn list(&self) -> Vec<Subscription> {
        self.records.values().map(snapshot_record).collect()
    }

    pub fn status(&self, id: SubscriptionId) -> Result<SubscriptionStatus, SubscriptionError> {
        Ok(self.record(id)?.status)
    }

    pub fn gap(&self, id: SubscriptionId) -> Result<Option<GapInfo>, SubscriptionError> {
        Ok(self.record(id)?.gap)
    }

    /// Offer one complete transaction batch to one subscription. Gap and
    /// duplicate-conflict conditions are returned as [`SubscriptionError`]
    /// after the subscription state has been updated (paused for gaps).
    pub fn apply_batch(
        &mut self,
        id: SubscriptionId,
        batch: &TransactionBatch,
        database: &Database,
    ) -> Result<SubscriptionOutcome, SubscriptionError> {
        let outcome = self.advance_one(id, batch, database);
        match outcome {
            SubscriptionOutcome::Paused { expected, observed } => Err(SubscriptionError::Gap {
                subscription: id,
                expected,
                observed,
            }),
            SubscriptionOutcome::Conflict {
                sequence,
                transaction_id,
            } => Err(SubscriptionError::DuplicateConflict {
                subscription: id,
                sequence,
                transaction_id,
            }),
            other => Ok(other),
        }
    }

    /// Fan one batch out to every subscription; per-subscription conditions
    /// are collected rather than propagated.
    pub fn observe_all(
        &mut self,
        batch: &TransactionBatch,
        database: &Database,
    ) -> SubscriptionFeedReport {
        let ids: Vec<SubscriptionId> = self.records.keys().copied().collect();
        let mut ticks = Vec::with_capacity(ids.len());
        for id in ids {
            let outcome = self.advance_one(id, batch, database);
            ticks.push(FeedTick {
                subscription_id: id,
                outcome,
            });
        }
        SubscriptionFeedReport { ticks }
    }

    /// Pull the next notification. Unacknowledged (inflight) notifications are
    /// redelivered first with their original identity, modelling acknowledgement
    /// loss and at-least-once delivery.
    pub fn poll(&mut self, id: SubscriptionId) -> Result<Option<Notification>, SubscriptionError> {
        let record = self.record_mut(id)?;
        if let Some(notification) = record.inflight.front() {
            return Ok(Some(notification.clone()));
        }
        if let Some(notification) = record.queue.pop_front() {
            record.inflight.push_back(notification.clone());
            return Ok(Some(notification));
        }
        Ok(None)
    }

    /// Return and claim every currently queued notification (they become
    /// inflight and can be redelivered until acknowledged).
    pub fn drain(&mut self, id: SubscriptionId) -> Result<Vec<Notification>, SubscriptionError> {
        let record = self.record_mut(id)?;
        let mut out = Vec::new();
        while let Some(notification) = record.queue.pop_front() {
            record.inflight.push_back(notification.clone());
            out.push(notification);
        }
        Ok(out)
    }

    /// Peek at the notification that [`Self::poll`] would return, without
    /// claiming it.
    pub fn peek(&self, id: SubscriptionId) -> Result<Option<Notification>, SubscriptionError> {
        let record = self.record(id)?;
        if let Some(notification) = record.inflight.front() {
            return Ok(Some(notification.clone()));
        }
        Ok(record.queue.front().cloned())
    }

    /// Acknowledge a notification by its stable id. Acknowledgement is
    /// idempotent and tolerates duplicate confirms.
    pub fn ack(
        &mut self,
        id: SubscriptionId,
        notification_id: NotificationId,
    ) -> Result<(), SubscriptionError> {
        let record = self.record_mut(id)?;
        if let Some(position) = record
            .inflight
            .iter()
            .position(|n| n.id == notification_id)
        {
            record.inflight.remove(position);
        }
        record.queue.retain(|n| n.id != notification_id);
        Ok(())
    }

    /// Acknowledge and discard all pending notifications for a subscription.
    pub fn ack_all(&mut self, id: SubscriptionId) -> Result<(), SubscriptionError> {
        let record = self.record_mut(id)?;
        record.inflight.clear();
        record.queue.clear();
        Ok(())
    }

    /// Explicitly reset a subscription: re-baseline at the current database
    /// state and supplied confirmed watermark, discard pending deliveries,
    /// but keep the subscription identity and the monotonic notification ids.
    pub fn reset(
        &mut self,
        id: SubscriptionId,
        database: &Database,
        watermark: u64,
    ) -> Result<Subscription, SubscriptionError> {
        let record = self.record_mut(id)?;
        let execution = execute(database, &record.query, &record.params, database.generation())?;
        record.baseline = execution.rows;
        record.watermark = watermark;
        record.next_sequence = watermark + 1;
        record.generation = database.generation();
        record.last_transaction_id = None;
        record.status = SubscriptionStatus::Active;
        record.gap = None;
        record.queue.clear();
        record.inflight.clear();
        Ok(snapshot_record(record))
    }

    /// Unregister and remove a subscription. Its name (if any) is released so
    /// a future registration may use it; existing subscriptions are untouched.
    pub fn remove(&mut self, id: SubscriptionId) -> Result<(), SubscriptionError> {
        let record = self
            .records
            .remove(&id)
            .ok_or(SubscriptionError::NotFound {
                subscription: id,
            })?;
        if let Some(name) = record.name {
            self.names.remove(&name.to_ascii_lowercase());
        }
        Ok(())
    }

    /// Resume a paused subscription at its original watermark (see
    /// [`SubscriptionRegistry::resume`]).
    pub fn resume(&mut self, id: SubscriptionId) -> Result<Subscription, SubscriptionError> {
        let record = self.record_mut(id)?;
        record.status = SubscriptionStatus::Active;
        record.gap = None;
        Ok(snapshot_record(record))
    }

    /// Resume after an explicit rebuild/fill at the given confirmed watermark
    /// (the sequence of the last contiguous transaction available to the
    /// subscription). The subscription identity is unchanged.
    pub fn resume_at(
        &mut self,
        id: SubscriptionId,
        watermark: u64,
    ) -> Result<Subscription, SubscriptionError> {
        let record = self.record_mut(id)?;
        record.status = SubscriptionStatus::Active;
        record.gap = None;
        record.watermark = watermark;
        record.next_sequence = watermark.saturating_add(1);
        Ok(snapshot_record(record))
    }

    /// Alias for [`SubscriptionRegistry::resume_at`].
    pub fn continue_from(
        &mut self,
        id: SubscriptionId,
        watermark: u64,
    ) -> Result<Subscription, SubscriptionError> {
        self.resume_at(id, watermark)
    }

    /// Persist this registry to an atomic text file.
    pub fn save(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<(), SubscriptionPersistError> {
        save_subscriptions(path, self)
    }

    /// Load subscription state from a file into this registry.
    pub fn load(
        &mut self,
        path: impl AsRef<Path>,
    ) -> Result<SubscriptionLoadReport, SubscriptionPersistError> {
        load_subscriptions(path, self)
    }

    pub(crate) fn records(&self) -> &BTreeMap<SubscriptionId, SubscriptionRecord> {
        &self.records
    }

    pub(crate) fn next_id_value(&self) -> SubscriptionId {
        self.next_id
    }

    pub(crate) fn restore_record(&mut self, record: SubscriptionRecord) {
        self.next_id = self.next_id.max(record.id.saturating_add(1));
        if let Some(name) = &record.name {
            self.names
                .insert(name.to_ascii_lowercase(), record.id);
        }
        self.records.insert(record.id, record);
    }

    fn record(&self, id: SubscriptionId) -> Result<&SubscriptionRecord, SubscriptionError> {
        self.records.get(&id).ok_or(SubscriptionError::NotFound {
            subscription: id,
        })
    }

    fn record_mut(
        &mut self,
        id: SubscriptionId,
    ) -> Result<&mut SubscriptionRecord, SubscriptionError> {
        self.records
            .get_mut(&id)
            .ok_or(SubscriptionError::NotFound {
                subscription: id,
            })
    }

    fn advance_one(
        &mut self,
        id: SubscriptionId,
        batch: &TransactionBatch,
        database: &Database,
    ) -> SubscriptionOutcome {
        let Some(record) = self.records.get_mut(&id) else {
            return SubscriptionOutcome::Error {
                message: format!("subscription {id} is not registered"),
            };
        };
        advance_record(record, batch, database)
    }
}

fn snapshot_record(record: &SubscriptionRecord) -> Subscription {
    let events = record
        .inflight
        .iter()
        .chain(record.queue.iter())
        .cloned()
        .collect();
    Subscription {
        id: record.id,
        name: record.name.clone(),
        sql: record.sql.clone(),
        params: record.params.clone(),
        watermark: record.watermark,
        generation: record.generation,
        rows: record.baseline.clone(),
        status: record.status,
        gap: record.gap,
        next_notification_id: record.next_notification_id,
        queued: record.queue.len(),
        unacked: record.inflight.len(),
        events,
    }
}

/// Apply one batch to a single subscription record. Sequence/watermark rules
/// and content comparison live here.
fn advance_record(
    record: &mut SubscriptionRecord,
    batch: &TransactionBatch,
    database: &Database,
) -> SubscriptionOutcome {
    if record.status == SubscriptionStatus::Paused {
        let expected = record.gap.map(|g| g.expected).unwrap_or(record.next_sequence);
        let observed = record.gap.map(|g| g.observed).unwrap_or(batch.sequence);
        return SubscriptionOutcome::Paused { expected, observed };
    }

    if batch.sequence < record.next_sequence {
        if batch.sequence + 1 == record.next_sequence
            && record.last_transaction_id == Some(batch.transaction_id)
        {
            return SubscriptionOutcome::Duplicate {
                sequence: batch.sequence,
                transaction_id: batch.transaction_id,
            };
        }
        return SubscriptionOutcome::Conflict {
            sequence: batch.sequence,
            transaction_id: batch.transaction_id,
        };
    }

    if batch.sequence > record.next_sequence {
        let gap = GapInfo {
            expected: record.next_sequence,
            observed: batch.sequence,
        };
        record.status = SubscriptionStatus::Paused;
        record.gap = Some(gap);
        return SubscriptionOutcome::Paused {
            expected: gap.expected,
            observed: gap.observed,
        };
    }

    // Exact contiguous sequence: the batch is a complete transaction. Re-run
    // the query to obtain ground-truth output at this transaction generation.
    let execution = match execute(database, &record.query, &record.params, batch.generation) {
        Ok(execution) => execution,
        Err(error) => {
            return SubscriptionOutcome::Error {
                message: error.to_string(),
            }
        }
    };
    let new_rows = execution.rows;

    record.watermark = batch.sequence;
    record.next_sequence = batch.sequence + 1;
    record.generation = batch.generation;
    record.last_transaction_id = Some(batch.transaction_id);

    if new_rows == record.baseline {
        let reason = if batch
            .changes
            .iter()
            .all(|change| {
                change.changed_columns.is_empty()
                    || change
                        .changed_columns
                        .iter()
                        .all(|column| !query_reads_column(&record.query, column))
            })
            && batch.changes.iter().any(|c| !c.changed_columns.is_empty())
        {
            UnchangedReason::UnreadColumns
        } else {
            UnchangedReason::IdenticalOutput
        };
        return SubscriptionOutcome::Unchanged {
            sequence: batch.sequence,
            reason,
        };
    }

    let notification = Notification {
        id: record.next_notification_id,
        subscription_id: record.id,
        sequence: batch.sequence,
        transaction_id: batch.transaction_id,
        generation: batch.generation,
        rows: new_rows.clone(),
    };
    record.next_notification_id = record.next_notification_id.saturating_add(1);
    record.baseline = new_rows;
    record.queue.push_back(notification.clone());
    SubscriptionOutcome::Notified(notification)
}

/// Columns whose values can affect the query output: projections, predicates
/// and ordering keys.
fn query_reads_column(query: &Query, column: &str) -> bool {
    let mut read = BTreeSet::new();
    for item in &query.projection {
        if let crate::dialect::SelectItem::Column(name) = item {
            read.insert(name.clone());
        }
    }
    let mut predicate_columns = Vec::new();
    query.predicate.visit_columns(&mut predicate_columns);
    read.extend(predicate_columns);
    read.extend(query.order_by.iter().map(|term| term.column.clone()));
    read.contains(column)
}

// ---------------------------------------------------------------------------
// Convenience aliases for callers that prefer different domain vocabulary.
// ---------------------------------------------------------------------------

/// Alias for [`Subscription`] (a subscriber handle/snapshot).
pub type Subscriber = Subscription;
/// Alias for [`Subscription`].
pub type SubscriptionHandle = Subscription;
/// Alias for [`Notification`].
pub type SubscriptionEvent = Notification;
/// Alias for [`Notification`].
pub type ChangeNotification = Notification;
/// Alias for [`SubscriptionRegistry`].
pub type SubscriptionManager = SubscriptionRegistry;
/// Alias for [`SubscriptionRegistry`].
pub type SubscriptionHub = SubscriptionRegistry;
/// Alias for [`SubscriptionRegistry`].
pub type SubscriptionStore = SubscriptionRegistry;

// ---------------------------------------------------------------------------
// Free-function convenience wrappers mirroring the `oracle` module style.
// ---------------------------------------------------------------------------

/// Register a subscription through a [`crate::engine::CacheDialect`].
pub fn subscribe(
    service: &mut crate::engine::CacheDialect,
    sql: &str,
    params: &[Value],
) -> Result<Subscription, SubscriptionError> {
    service.subscribe(sql, params)
}

/// Pull the next notification for a subscription id.
pub fn poll(
    service: &mut crate::engine::CacheDialect,
    id: SubscriptionId,
) -> Result<Option<Notification>, SubscriptionError> {
    service.poll_subscription(id)
}

/// Acknowledge a notification by id.
pub fn acknowledge(
    service: &mut crate::engine::CacheDialect,
    id: SubscriptionId,
    notification_id: NotificationId,
) -> Result<(), SubscriptionError> {
    service.acknowledge_subscription(id, notification_id)
}

/// Resume a paused subscription at its original watermark.
pub fn resume(
    service: &mut crate::engine::CacheDialect,
    id: SubscriptionId,
) -> Result<Subscription, SubscriptionError> {
    service.resume_subscription(id)
}

/// Explicitly reset a subscription to the current watermark.
pub fn reset(
    service: &mut crate::engine::CacheDialect,
    id: SubscriptionId,
) -> Result<Subscription, SubscriptionError> {
    service.reset_subscription(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_set_covers_projection_predicate_and_order() {
        let query = parse_query("select id,name from users where age >= 18 order by id").unwrap();
        assert!(query_reads_column(&query, "id"));
        assert!(query_reads_column(&query, "name"));
        assert!(query_reads_column(&query, "age"));
        assert!(!query_reads_column(&query, "note"));
    }
}
