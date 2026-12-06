//! Unified persistent receipt contract.
//!
//! Three durable operations share one receipt vocabulary and one lifecycle:
//!
//! * [`ReceiptKind::Publish`] — a query result is published into the cache
//!   (结果发布);
//! * [`ReceiptKind::Invalidation`] — a committed transaction is applied as
//!   semantic cache invalidation (事务失效);
//! * [`ReceiptKind::Reconcile`] — the change feed is reconciled at a database
//!   generation (feed reconcile).
//!
//! Every receipt carries the coordinate frontier observed *before* the
//! operation (`predecessor_generation` / `predecessor_watermark`, the 前置代)
//! and the frontier reached when the effect commits
//! (`final_generation` / `final_watermark`, the 最终水位).
//!
//! A receipt moves through exactly three states:
//!
//! 1. [`ReceiptState::NotStarted`] — the plan/predecessor coordinates are
//!    durably recorded before the effect;
//! 2. [`ReceiptState::Committed`] — the operation's effect is committed and the
//!    commit record is fsynced, but the result has not yet been handed back to
//!    the client;
//! 3. [`ReceiptState::Returned`] — the handoff to the client was explicitly
//!    acknowledged.
//!
//! Recovery never advances `Committed` to `Returned` on its own: if the process
//! exits in the commit/return window, reopening the log confirms the effect
//! (the receipt is `Committed` with its effect payload) but cannot fabricate a
//! client receipt.
//!
//! The on-disk format is an append-only, line-oriented event log with header
//! `cachedialect-receipt-v1`. Each transition appends a full receipt record;
//! replay takes the latest record per receipt id. Reclamation compacts the log
//! and only removes `Returned` receipts whose final coordinates are strictly
//! older than the oldest relevant read view.

use crate::cache::ReadView;
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};

const HEADER: &str = "cachedialect-receipt-v1\n";
const TAG_RECORD: &str = "R";

/// Which of the three contracted operations a receipt records.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReceiptKind {
    /// Result publication into the cache.
    Publish,
    /// Transaction-driven semantic invalidation.
    Invalidation,
    /// Explicit feed reconciliation.
    Reconcile,
}

impl ReceiptKind {
    /// Canonical on-disk / wire token.
    pub fn token(self) -> &'static str {
        match self {
            Self::Publish => "publish",
            Self::Invalidation => "invalidation",
            Self::Reconcile => "reconcile",
        }
    }

    /// Parse a wire token, accepting the obvious vocabulary aliases.
    pub fn parse_token(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "publish" | "publication" | "published" | "result-publish" | "cache-publish" => {
                Some(Self::Publish)
            }
            "invalidation"
            | "invalidate"
            | "invalidated"
            | "transaction-invalidation"
            | "tx-invalidation" => Some(Self::Invalidation),
            "reconcile" | "reconciliation" | "feed-reconcile" | "feed-reconciliation" => {
                Some(Self::Reconcile)
            }
            _ => None,
        }
    }

    /// Human-readable operation name.
    pub fn label(self) -> &'static str {
        match self {
            Self::Publish => "result publication",
            Self::Invalidation => "transaction invalidation",
            Self::Reconcile => "feed reconcile",
        }
    }
}

impl Display for ReceiptKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.token())
    }
}

/// Lifecycle state of a receipt.
///
/// The contract exposes exactly these three states so that a crash in the
/// commit/return window is distinguishable from both a planned-but-uncommitted
/// operation and a fully acknowledged one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReceiptState {
    /// 未开始: the receipt plan and predecessor coordinates are recorded, but
    /// the operation's effect has not committed.
    NotStarted = 0,
    /// 已提交未返回: the effect is committed and durable; the client handoff has
    /// not been acknowledged.
    Committed = 1,
    /// 已返回: the result was returned to (and acknowledged by) the caller.
    Returned = 2,
}

impl ReceiptState {
    /// Canonical wire token.
    pub fn token(self) -> &'static str {
        match self {
            Self::NotStarted => "not-started",
            Self::Committed => "committed",
            Self::Returned => "returned",
        }
    }

    /// Parse a wire token, accepting common synonyms used by schedules and
    /// audits.
    pub fn parse_token(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "not-started" | "not_started" | "unstarted" | "pending" | "planned" | "created" => {
                Some(Self::NotStarted)
            }
            "committed"
            | "committed-not-returned"
            | "committed_unreturned"
            | "durable"
            | "in-flight"
            | "inflight"
            | "unreturned"
            | "awaiting-return" => Some(Self::Committed),
            "returned" | "delivered" | "acknowledged" | "acked" | "ack" | "complete"
            | "completed" | "done" => Some(Self::Returned),
            _ => None,
        }
    }

    /// True for the terminal, client-acknowledged state.
    pub fn is_returned(self) -> bool {
        self == Self::Returned
    }
}

impl Display for ReceiptState {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.token())
    }
}

/// Kind-specific effect summary carried by a committed receipt.
///
/// All fields are optional so the same envelope serves all three operations;
/// the constructors fill the fields relevant to each kind.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReceiptEffect {
    /// Published cache entry id (`Publish`).
    pub entry_id: Option<u64>,
    /// Stable query key hash (`Publish`).
    pub key_hash: Option<u64>,
    /// Transaction id (`Invalidation`).
    pub transaction_id: Option<u64>,
    /// Feed sequence / watermark coordinate of the operation
    /// (`Invalidation` / `Reconcile`).
    pub feed_sequence: Option<u64>,
    /// Cache entry ids invalidated or conservatively retired by the effect.
    pub invalidated_entries: Vec<u64>,
    /// Optional free-form detail (encoded safely in the log).
    pub detail: Option<String>,
}

impl ReceiptEffect {
    /// Effect of a successful result publication.
    pub fn publish(entry_id: u64, key_hash: u64) -> Self {
        Self {
            entry_id: Some(entry_id),
            key_hash: Some(key_hash),
            ..Self::default()
        }
    }

    /// Effect of a committed transaction's invalidation pass.
    pub fn invalidation(
        transaction_id: u64,
        feed_sequence: u64,
        invalidated_entries: impl IntoIterator<Item = u64>,
    ) -> Self {
        Self {
            transaction_id: Some(transaction_id),
            feed_sequence: Some(feed_sequence),
            invalidated_entries: invalidated_entries.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Effect of a feed reconciliation pass that retired entries.
    pub fn reconcile(feed_sequence: u64, retired_entries: impl IntoIterator<Item = u64>) -> Self {
        Self {
            feed_sequence: Some(feed_sequence),
            invalidated_entries: retired_entries.into_iter().collect(),
            detail: Some("feed reconciliation conservatively retired entries".into()),
            ..Self::default()
        }
    }

    /// Attach a detail string.
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

/// One receipt in the unified contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// Process-local monotonic receipt id, never reused after reclamation.
    pub id: u64,
    /// Which operation kind this receipt belongs to.
    pub kind: ReceiptKind,
    /// Current lifecycle state (latest replayed transition).
    pub state: ReceiptState,
    /// 前置代: coordinate frontier before the operation started.
    pub predecessor_generation: u64,
    /// Predecessor feed watermark before the operation started.
    pub predecessor_watermark: u64,
    /// 最终水位/最终代: coordinate frontier reached at commit.
    pub final_generation: u64,
    pub final_watermark: u64,
    /// Committed effect payload.
    pub effect: ReceiptEffect,
}

impl Receipt {
    /// The predecessor coordinate pair.
    pub fn predecessor(&self) -> (u64, u64) {
        (self.predecessor_generation, self.predecessor_watermark)
    }

    /// The final coordinate pair.
    pub fn final_coordinates(&self) -> (u64, u64) {
        (self.final_generation, self.final_watermark)
    }

    /// True when the effect is committed but the client handoff is open.
    pub fn committed_not_returned(&self) -> bool {
        self.state == ReceiptState::Committed
    }
}

/// Deterministic fault points for crash-window schedules.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReceiptFault {
    #[default]
    None,
    /// `begin` fails before writing the plan record.
    BeforeBegin,
    /// `commit` fails before appending the durable `Committed` record.
    BeforeCommit,
    /// The `Committed` record is appended and fsynced, then `commit` returns an
    /// injected error before the caller can mark the receipt `Returned`. This
    /// models a process exit in the commit/return window.
    AfterCommit,
}

#[derive(Debug)]
pub enum ReceiptError {
    Io(std::io::Error),
    Invalid(String),
    NotFound(u64),
    IllegalTransition {
        id: u64,
        from: ReceiptState,
        to: ReceiptState,
    },
    /// A publication whose predecessor frontier is older than a frontier
    /// already committed by a newer invalidation/reconcile.
    StalePublish {
        id: u64,
        predecessor_generation: u64,
        predecessor_watermark: u64,
        current_generation: u64,
        current_watermark: u64,
    },
    Injected(&'static str),
}

impl Display for ReceiptError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "receipt log io: {e}"),
            Self::Invalid(e) => write!(f, "invalid receipt log: {e}"),
            Self::NotFound(id) => write!(f, "receipt {id} not found"),
            Self::IllegalTransition { id, from, to } => {
                write!(f, "receipt {id} cannot transition {from} -> {to}")
            }
            Self::StalePublish {
                id,
                predecessor_generation,
                predecessor_watermark,
                current_generation,
                current_watermark,
            } => write!(
                f,
                "stale publish receipt {id}: predecessor gen {predecessor_generation}/wm {predecessor_watermark} \
                 is behind committed frontier gen {current_generation}/wm {current_watermark}; \
                 it must not overwrite newer invalidation"
            ),
            Self::Injected(stage) => write!(f, "injected receipt failure at {stage}"),
        }
    }
}

impl std::error::Error for ReceiptError {}

impl From<std::io::Error> for ReceiptError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

/// Summary of a reclamation pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReclaimReport {
    /// Receipt ids removed.
    pub removed: Vec<u64>,
    /// Receipts retained after the pass.
    pub retained: usize,
    /// Whether the on-disk log was rewritten (compacted).
    pub rewritten: bool,
    /// Number of retired cache entries reclaimed at the same horizon by the
    /// owning service (0 when the log is used standalone).
    pub retired_cache_entries: usize,
}

/// Read-only audit view of the receipt contract, suitable for reopen audits.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReceiptAudit {
    pub total: usize,
    pub not_started: usize,
    pub committed: usize,
    pub returned: usize,
    pub publish: usize,
    pub invalidation: usize,
    pub reconcile: usize,
    /// Ids of receipts in `Committed` state: effects confirmed durable but
    /// never acknowledged as returned to a client.
    pub unreturned: Vec<u64>,
    pub frontier_generation: u64,
    pub frontier_watermark: u64,
    pub durable: bool,
    pub path: Option<String>,
}

/// The unified receipt contract: an in-memory index over an optional durable
/// append-only journal.
///
/// Use [`ReceiptLog::new_in_memory`] for process-local schedules or
/// [`ReceiptLog::open`] for a persistent contract that survives process restart.
/// `ReceiptStore` and `ReceiptContract` are accepted as aliases for the same
/// type.
#[derive(Clone, Debug)]
pub struct ReceiptLog {
    path: Option<PathBuf>,
    receipts: BTreeMap<u64, Receipt>,
    next_id: u64,
    next_event: u64,
    frontier_generation: u64,
    frontier_watermark: u64,
    fault: ReceiptFault,
}

impl Default for ReceiptLog {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl ReceiptLog {
    /// Create a process-local receipt contract with no durable file.
    pub fn new_in_memory() -> Self {
        Self {
            path: None,
            receipts: BTreeMap::new(),
            next_id: 1,
            next_event: 1,
            frontier_generation: 0,
            frontier_watermark: 0,
            fault: ReceiptFault::None,
        }
    }

    /// Open (or create) a persistent receipt journal at `path`, replaying all
    /// records. A torn final record (crash mid-append) is ignored as a partial
    /// tail; any other malformed line is an error.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ReceiptError> {
        Self::open_log(path)
    }

    /// Alias for [`ReceiptLog::open`] in persistence vocabulary.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ReceiptError> {
        Self::open_log(path)
    }

    fn open_log(path: impl AsRef<Path>) -> Result<Self, ReceiptError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        if !path.exists() {
            fs::write(&path, HEADER)?;
        }
        let text = fs::read_to_string(&path)?;
        let mut lines = text.lines();
        let header = lines
            .next()
            .ok_or_else(|| ReceiptError::Invalid("empty receipt log".into()))?;
        if header != HEADER.trim_end() {
            return Err(ReceiptError::Invalid(format!(
                "unknown receipt log header {header:?}"
            )));
        }
        let mut log = Self {
            path: Some(path),
            receipts: BTreeMap::new(),
            next_id: 1,
            next_event: 1,
            frontier_generation: 0,
            frontier_watermark: 0,
            fault: ReceiptFault::None,
        };
        let records: Vec<&str> = lines.filter(|l| !l.trim().is_empty()).collect();
        let last = records.len().saturating_sub(1);
        for (index, line) in records.iter().enumerate() {
            match decode_event(line) {
                Ok((event, receipt)) => {
                    log.next_id = log.next_id.max(receipt.id + 1);
                    log.next_event = log.next_event.max(event + 1);
                    log.frontier_generation = log.frontier_generation.max(receipt.final_generation);
                    log.frontier_watermark = log.frontier_watermark.max(receipt.final_watermark);
                    log.receipts.insert(receipt.id, receipt);
                }
                Err(error) if index == last => {
                    // Torn append from a process killed mid-write: the previous
                    // complete record already carries the authoritative state.
                    eprintln!("receipt log: ignoring torn tail record: {error}");
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(log)
    }

    /// The backing journal path, if durable.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Whether transitions are fsynced to a file.
    pub fn durable(&self) -> bool {
        self.path.is_some()
    }

    /// Install a deterministic fault schedule.
    pub fn set_fault(&mut self, fault: ReceiptFault) {
        self.fault = fault;
    }

    /// Current fault schedule.
    pub fn fault(&self) -> ReceiptFault {
        self.fault
    }

    /// Number of receipts known (latest state per id).
    pub fn len(&self) -> usize {
        self.receipts.len()
    }

    /// Whether no receipts exist.
    pub fn is_empty(&self) -> bool {
        self.receipts.is_empty()
    }

    /// Fetch the latest receipt state.
    pub fn get(&self, id: u64) -> Option<&Receipt> {
        self.receipts.get(&id)
    }

    /// All receipts ordered by id.
    pub fn iter(&self) -> impl Iterator<Item = &Receipt> {
        self.receipts.values()
    }

    /// Current state of a receipt.
    pub fn state(&self, id: u64) -> Option<ReceiptState> {
        self.receipts.get(&id).map(|r| r.state)
    }

    /// Ids of receipts that are committed but not yet acknowledged returned.
    pub fn unreturned_ids(&self) -> Vec<u64> {
        self.receipts
            .values()
            .filter(|r| r.state == ReceiptState::Committed)
            .map(|r| r.id)
            .collect()
    }

    /// Monotonic coordinate frontier across all replayed/committed records.
    pub fn frontier(&self) -> (u64, u64) {
        (self.frontier_generation, self.frontier_watermark)
    }

    /// Build the reopen audit snapshot.
    pub fn audit(&self) -> ReceiptAudit {
        let mut audit = ReceiptAudit {
            total: self.receipts.len(),
            durable: self.path.is_some(),
            path: self.path.as_ref().map(|p| p.display().to_string()),
            frontier_generation: self.frontier_generation,
            frontier_watermark: self.frontier_watermark,
            ..ReceiptAudit::default()
        };
        for receipt in self.receipts.values() {
            match receipt.state {
                ReceiptState::NotStarted => audit.not_started += 1,
                ReceiptState::Committed => {
                    audit.committed += 1;
                    audit.unreturned.push(receipt.id);
                }
                ReceiptState::Returned => audit.returned += 1,
            }
            match receipt.kind {
                ReceiptKind::Publish => audit.publish += 1,
                ReceiptKind::Invalidation => audit.invalidation += 1,
                ReceiptKind::Reconcile => audit.reconcile += 1,
            }
        }
        audit.unreturned.sort_unstable();
        audit
    }

    /// Begin an operation: record `NotStarted` with the predecessor frontier.
    pub fn begin(
        &mut self,
        kind: ReceiptKind,
        predecessor_generation: u64,
        predecessor_watermark: u64,
    ) -> Result<Receipt, ReceiptError> {
        if self.fault == ReceiptFault::BeforeBegin {
            return Err(ReceiptError::Injected("before-begin"));
        }
        let id = self.next_id;
        self.next_id += 1;
        let receipt = Receipt {
            id,
            kind,
            state: ReceiptState::NotStarted,
            predecessor_generation,
            predecessor_watermark,
            // Final coordinates are unknown until commit; the current frontier
            // is the conservative placeholder and is replaced at commit.
            final_generation: predecessor_generation,
            final_watermark: predecessor_watermark,
            effect: ReceiptEffect::default(),
        };
        let event = self.next_event;
        self.next_event += 1;
        self.append(event, &receipt)?;
        self.receipts.insert(id, receipt.clone());
        Ok(receipt)
    }

    /// Alias for [`ReceiptLog::begin`].
    pub fn start(
        &mut self,
        kind: ReceiptKind,
        predecessor_generation: u64,
        predecessor_watermark: u64,
    ) -> Result<Receipt, ReceiptError> {
        self.begin(kind, predecessor_generation, predecessor_watermark)
    }

    /// Commit an operation effect: `NotStarted -> Committed` with final
    /// coordinates and effect payload. The record is fsynced before this
    /// returns (unless an injected pre-commit fault fires).
    pub fn commit(
        &mut self,
        id: u64,
        final_generation: u64,
        final_watermark: u64,
        effect: ReceiptEffect,
    ) -> Result<Receipt, ReceiptError> {
        let mut receipt = self
            .receipts
            .get(&id)
            .cloned()
            .ok_or(ReceiptError::NotFound(id))?;
        if receipt.state != ReceiptState::NotStarted {
            return Err(ReceiptError::IllegalTransition {
                id,
                from: receipt.state,
                to: ReceiptState::Committed,
            });
        }
        if self.fault == ReceiptFault::BeforeCommit {
            return Err(ReceiptError::Injected("before-commit"));
        }
        receipt.state = ReceiptState::Committed;
        receipt.final_generation = final_generation;
        receipt.final_watermark = final_watermark;
        receipt.effect = effect;
        let event = self.next_event;
        self.next_event += 1;
        self.append(event, &receipt)?;
        self.frontier_generation = self.frontier_generation.max(final_generation);
        self.frontier_watermark = self.frontier_watermark.max(final_watermark);
        self.receipts.insert(id, receipt.clone());
        if self.fault == ReceiptFault::AfterCommit {
            // The durable Committed record is already on disk. The caller never
            // gets to mark Returned: this is the crash/commit-return window.
            return Err(ReceiptError::Injected("receipt-committed-before-return"));
        }
        Ok(receipt)
    }

    /// Commit a publication under the ordering contract: a publish whose
    /// predecessor frontier is behind a frontier already committed by a newer
    /// invalidation/reconcile is rejected as stale and can never overwrite the
    /// newer invalidation.
    pub fn commit_publish(
        &mut self,
        id: u64,
        final_generation: u64,
        final_watermark: u64,
        effect: ReceiptEffect,
    ) -> Result<Receipt, ReceiptError> {
        let stale = {
            let Some(receipt) = self.receipts.get(&id) else {
                return Err(ReceiptError::NotFound(id));
            };
            receipt.state == ReceiptState::NotStarted
                && (receipt.predecessor_generation < self.frontier_generation
                    || receipt.predecessor_watermark < self.frontier_watermark)
        };
        if stale {
            let receipt = self.receipts.get(&id).expect("checked above");
            return Err(ReceiptError::StalePublish {
                id,
                predecessor_generation: receipt.predecessor_generation,
                predecessor_watermark: receipt.predecessor_watermark,
                current_generation: self.frontier_generation,
                current_watermark: self.frontier_watermark,
            });
        }
        self.commit(id, final_generation, final_watermark, effect)
    }

    /// Acknowledge the client handoff: `Committed -> Returned`. Idempotent for
    /// an already-`Returned` receipt. Recovery never calls this automatically.
    pub fn mark_returned(&mut self, id: u64) -> Result<Receipt, ReceiptError> {
        let mut receipt = self
            .receipts
            .get(&id)
            .cloned()
            .ok_or(ReceiptError::NotFound(id))?;
        match receipt.state {
            ReceiptState::Returned => return Ok(receipt),
            ReceiptState::Committed => {}
            ReceiptState::NotStarted => {
                return Err(ReceiptError::IllegalTransition {
                    id,
                    from: ReceiptState::NotStarted,
                    to: ReceiptState::Returned,
                });
            }
        }
        receipt.state = ReceiptState::Returned;
        let event = self.next_event;
        self.next_event += 1;
        self.append(event, &receipt)?;
        self.receipts.insert(id, receipt.clone());
        Ok(receipt)
    }

    /// Alias for [`ReceiptLog::mark_returned`].
    pub fn acknowledge(&mut self, id: u64) -> Result<Receipt, ReceiptError> {
        self.mark_returned(id)
    }

    /// Short alias for [`ReceiptLog::mark_returned`] (client acknowledgement).
    pub fn ack(&mut self, id: u64) -> Result<Receipt, ReceiptError> {
        self.mark_returned(id)
    }

    /// Alias for [`ReceiptLog::mark_returned`].
    pub fn mark_delivered(&mut self, id: u64) -> Result<Receipt, ReceiptError> {
        self.mark_returned(id)
    }

    /// One-shot record of a fully acknowledged publication.
    pub fn record_publish(
        &mut self,
        predecessor: (u64, u64),
        final_coordinates: (u64, u64),
        effect: ReceiptEffect,
    ) -> Result<Receipt, ReceiptError> {
        let planned = self.begin(ReceiptKind::Publish, predecessor.0, predecessor.1)?;
        let committed =
            self.commit_publish(planned.id, final_coordinates.0, final_coordinates.1, effect)?;
        self.mark_returned(committed.id)
    }

    /// One-shot record of a fully acknowledged transaction invalidation.
    pub fn record_invalidation(
        &mut self,
        predecessor: (u64, u64),
        final_coordinates: (u64, u64),
        effect: ReceiptEffect,
    ) -> Result<Receipt, ReceiptError> {
        let planned = self.begin(ReceiptKind::Invalidation, predecessor.0, predecessor.1)?;
        let committed =
            self.commit(planned.id, final_coordinates.0, final_coordinates.1, effect)?;
        self.mark_returned(committed.id)
    }

    /// One-shot record of a fully acknowledged feed reconciliation.
    pub fn record_reconcile(
        &mut self,
        predecessor: (u64, u64),
        final_coordinates: (u64, u64),
        effect: ReceiptEffect,
    ) -> Result<Receipt, ReceiptError> {
        let planned = self.begin(ReceiptKind::Reconcile, predecessor.0, predecessor.1)?;
        let committed =
            self.commit(planned.id, final_coordinates.0, final_coordinates.1, effect)?;
        self.mark_returned(committed.id)
    }

    /// Reclaim receipts older than the oldest relevant read view.
    ///
    /// Safety rules:
    /// * only `Returned` receipts are eligible — `NotStarted` and `Committed`
    ///   receipts are unresolved audit evidence and are always retained;
    /// * a receipt is eligible only when its final coordinates are behind the
    ///   view horizon on the generation axis and not ahead on the watermark
    ///   axis, so reclamation never crosses a read view that may still need
    ///   the record.
    ///
    /// When the log is durable and something was removed, the journal is
    /// atomically compacted (tmp file + rename).
    pub fn reclaim_before_view(
        &mut self,
        oldest_view: ReadView,
    ) -> Result<ReclaimReport, ReceiptError> {
        self.reclaim_before(oldest_view.generation, oldest_view.feed_watermark)
    }

    /// Horizon-gated reclamation with explicit coordinates.
    pub fn reclaim_before(
        &mut self,
        horizon_generation: u64,
        horizon_watermark: u64,
    ) -> Result<ReclaimReport, ReceiptError> {
        let mut removed = Vec::new();
        for (id, receipt) in self.receipts.iter() {
            let eligible = receipt.state == ReceiptState::Returned
                && receipt.final_generation < horizon_generation
                && receipt.final_watermark <= horizon_watermark;
            if eligible {
                removed.push(*id);
            }
        }
        let retained = self.receipts.len() - removed.len();
        for id in &removed {
            self.receipts.remove(id);
        }
        let rewritten = if !removed.is_empty() {
            if let Some(path) = self.path.clone() {
                self.rewrite(&path)?;
                true
            } else {
                false
            }
        } else {
            false
        };
        Ok(ReclaimReport {
            removed,
            retained,
            rewritten,
            ..ReclaimReport::default()
        })
    }

    /// Atomically rewrite the journal containing only the latest state of each
    /// retained receipt.
    fn rewrite(&mut self, path: &Path) -> Result<(), ReceiptError> {
        let tmp = temp_path(path);
        let mut text = String::from(HEADER);
        for receipt in self.receipts.values() {
            let event = self.next_event;
            self.next_event += 1;
            text.push_str(&encode_event(event, receipt));
            text.push('\n');
        }
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp)?;
            file.write_all(text.as_bytes())?;
            file.sync_all()?;
        }
        fs::rename(&tmp, path)?;
        sync_parent_dir(path);
        Ok(())
    }

    fn append(&self, event: u64, receipt: &Receipt) -> Result<(), ReceiptError> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let line = format!("{}{}", encode_event(event, receipt), '\n');
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(line.as_bytes())?;
        file.sync_all()?;
        Ok(())
    }
}

/// Alias matching the "receipt store" vocabulary used by persistence callers.
pub type ReceiptStore = ReceiptLog;
/// Alias matching the task's "receipt contract" vocabulary.
pub type ReceiptContract = ReceiptLog;
/// Alias for callers that think of the journal as a receipt journal.
pub type ReceiptJournal = ReceiptLog;

fn temp_path(path: &Path) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(".tmp");
    PathBuf::from(value)
}

fn sync_parent_dir(path: &Path) {
    if let Some(parent) = path.parent() {
        if let Ok(dir) = fs::File::open(parent) {
            let _ = dir.sync_all();
        }
    }
}

fn encode_event(event: u64, receipt: &Receipt) -> String {
    let e = &receipt.effect;
    let invalidated = e
        .invalidated_entries
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{TAG_RECORD}\t{id}\t{event}\t{kind}\t{state}\t{pg}\t{pw}\t{fg}\t{fw}\t{entry}\t{hash}\t{tx}\t{seq}\t{invalidated}\t{detail}",
        id = receipt.id,
        event = event,
        kind = receipt.kind.token(),
        state = receipt.state.token(),
        pg = receipt.predecessor_generation,
        pw = receipt.predecessor_watermark,
        fg = receipt.final_generation,
        fw = receipt.final_watermark,
        entry = opt_u64(e.entry_id),
        hash = opt_u64(e.key_hash),
        tx = opt_u64(e.transaction_id),
        seq = opt_u64(e.feed_sequence),
        invalidated = invalidated,
        detail = hex(&e.detail.as_deref().unwrap_or("")),
    )
}

fn decode_event(line: &str) -> Result<(u64, Receipt), ReceiptError> {
    let fields: Vec<&str> = line.split('\t').collect();
    if fields.len() != 15 || fields[0] != TAG_RECORD {
        return Err(ReceiptError::Invalid(format!(
            "bad receipt record: {line:?}"
        )));
    }
    let id = parse_u64(fields[1])?;
    let event = parse_u64(fields[2])?;
    let kind = ReceiptKind::parse_token(fields[3])
        .ok_or_else(|| ReceiptError::Invalid(format!("unknown receipt kind {}", fields[3])))?;
    let state = ReceiptState::parse_token(fields[4])
        .ok_or_else(|| ReceiptError::Invalid(format!("unknown receipt state {}", fields[4])))?;
    let predecessor_generation = parse_u64(fields[5])?;
    let predecessor_watermark = parse_u64(fields[6])?;
    let final_generation = parse_u64(fields[7])?;
    let final_watermark = parse_u64(fields[8])?;
    let entry_id = parse_opt_u64(fields[9])?;
    let key_hash = parse_opt_u64(fields[10])?;
    let transaction_id = parse_opt_u64(fields[11])?;
    let feed_sequence = parse_opt_u64(fields[12])?;
    let invalidated_entries = if fields[13].is_empty() {
        Vec::new()
    } else {
        fields[13]
            .split(',')
            .map(parse_u64)
            .collect::<Result<Vec<_>, _>>()?
    };
    let detail = unhex(fields[14])?;
    Ok((
        event,
        Receipt {
            id,
            kind,
            state,
            predecessor_generation,
            predecessor_watermark,
            final_generation,
            final_watermark,
            effect: ReceiptEffect {
                entry_id,
                key_hash,
                transaction_id,
                feed_sequence,
                invalidated_entries,
                detail: if detail.is_empty() {
                    None
                } else {
                    Some(detail)
                },
            },
        },
    ))
}

fn opt_u64(value: Option<u64>) -> String {
    value.map(|v| v.to_string()).unwrap_or_else(|| "-".into())
}

fn parse_opt_u64(value: &str) -> Result<Option<u64>, ReceiptError> {
    if value == "-" {
        Ok(None)
    } else {
        parse_u64(value).map(Some)
    }
}

fn parse_u64(value: &str) -> Result<u64, ReceiptError> {
    value
        .parse()
        .map_err(|_| ReceiptError::Invalid(format!("bad integer {value}")))
}

fn hex(value: &str) -> String {
    value
        .as_bytes()
        .iter()
        .map(|v| format!("{v:02x}"))
        .collect()
}

fn unhex(value: &str) -> Result<String, ReceiptError> {
    if value.len() % 2 != 0 {
        return Err(ReceiptError::Invalid("odd hex string".into()));
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().chunks(2) {
        let text =
            std::str::from_utf8(pair).map_err(|_| ReceiptError::Invalid("bad hex".into()))?;
        bytes.push(
            u8::from_str_radix(text, 16).map_err(|_| ReceiptError::Invalid("bad hex".into()))?,
        );
    }
    String::from_utf8(bytes).map_err(|_| ReceiptError::Invalid("hex is not utf8".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_and_kind_tokens_round_trip() {
        for state in [
            ReceiptState::NotStarted,
            ReceiptState::Committed,
            ReceiptState::Returned,
        ] {
            assert_eq!(ReceiptState::parse_token(state.token()), Some(state));
        }
        for kind in [
            ReceiptKind::Publish,
            ReceiptKind::Invalidation,
            ReceiptKind::Reconcile,
        ] {
            assert_eq!(ReceiptKind::parse_token(kind.token()), Some(kind));
        }
        assert_eq!(
            ReceiptState::parse_token("delivered"),
            Some(ReceiptState::Returned)
        );
        assert_eq!(
            ReceiptKind::parse_token("reconciliation"),
            Some(ReceiptKind::Reconcile)
        );
    }

    #[test]
    fn in_memory_lifecycle_is_strict_and_idempotent() {
        let mut log = ReceiptLog::new_in_memory();
        let planned = log.begin(ReceiptKind::Invalidation, 1, 1).unwrap();
        assert_eq!(planned.state, ReceiptState::NotStarted);
        assert_eq!(planned.predecessor_generation, 1);
        let committed = log
            .commit(planned.id, 2, 2, ReceiptEffect::invalidation(7, 2, [3, 9]))
            .unwrap();
        assert_eq!(committed.state, ReceiptState::Committed);
        assert_eq!(committed.final_generation, 2);
        assert_eq!(committed.effect.invalidated_entries, vec![3, 9]);
        assert!(log.unreturned_ids().contains(&planned.id));
        // Cannot commit twice.
        assert!(log
            .commit(planned.id, 2, 2, ReceiptEffect::default())
            .is_err());
        let returned = log.mark_returned(planned.id).unwrap();
        assert_eq!(returned.state, ReceiptState::Returned);
        // Ack is idempotent.
        assert_eq!(
            log.mark_returned(planned.id).unwrap().state,
            ReceiptState::Returned
        );
        assert!(log.unreturned_ids().is_empty());
        // Cannot return a receipt that never committed.
        let other = log.begin(ReceiptKind::Publish, 2, 2).unwrap();
        assert!(log.mark_returned(other.id).is_err());
    }

    #[test]
    fn stale_publish_behind_newer_invalidation_is_rejected() {
        let mut log = ReceiptLog::new_in_memory();
        let stale_publish = log.begin(ReceiptKind::Publish, 0, 0).unwrap();
        let invalidation = log
            .record_invalidation((0, 0), (1, 1), ReceiptEffect::invalidation(1, 1, [1]))
            .unwrap();
        assert_eq!(invalidation.state, ReceiptState::Returned);
        let error = log
            .commit_publish(stale_publish.id, 1, 1, ReceiptEffect::publish(10, 0xdead))
            .unwrap_err();
        assert!(matches!(error, ReceiptError::StalePublish { .. }));
        // The stale receipt never reached Committed.
        assert_eq!(log.state(stale_publish.id), Some(ReceiptState::NotStarted));
        // A fresh publish at the new frontier is accepted.
        let fresh = log.begin(ReceiptKind::Publish, 1, 1).unwrap();
        assert!(log
            .commit_publish(fresh.id, 1, 1, ReceiptEffect::publish(11, 0xbeef))
            .is_ok());
    }

    #[test]
    fn reclaim_respects_view_horizon_and_unresolved_receipts() {
        let mut log = ReceiptLog::new_in_memory();
        let old_returned = log
            .record_publish((0, 0), (1, 1), ReceiptEffect::publish(1, 1))
            .unwrap();
        let old_committed = log.begin(ReceiptKind::Invalidation, 1, 1).unwrap();
        log.commit(
            old_committed.id,
            2,
            2,
            ReceiptEffect::invalidation(1, 2, []),
        )
        .unwrap();
        let recent_returned = log
            .record_reconcile((2, 2), (9, 9), ReceiptEffect::reconcile(9, [42]))
            .unwrap();
        let report = log
            .reclaim_before_view(ReadView {
                generation: 5,
                feed_watermark: 5,
            })
            .unwrap();
        assert_eq!(report.removed, vec![old_returned.id]);
        assert!(log.get(old_committed.id).is_some());
        assert!(log.get(recent_returned.id).is_some());
        // At the current horizon nothing is reclaimable.
        let report = log
            .reclaim_before_view(ReadView {
                generation: 9,
                feed_watermark: 9,
            })
            .unwrap();
        assert!(report.removed.is_empty());
    }
}
