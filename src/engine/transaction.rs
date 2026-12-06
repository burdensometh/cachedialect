//! Interactive transactions with staged writes, read-your-writes queries,
//! optimistic read-conflict detection and net-change folding.
//!
//! A [`Transaction`] is an owned handle: it keeps a private snapshot of the
//! database at `begin` time plus a folded overlay of staged mutations. It never
//! borrows the [`CacheDialect`] service, so other committed transactions can
//! interleave through the service while the handle is alive. Nothing a
//! transaction does before commit touches the shared database, change feed or
//! cache.
//!
//! At commit the staged mutations are folded per row into the single net
//! image between the pre-commit and post-commit state. Rows the transaction
//! read (through its queries) that gained a newer committed version are
//! reported as a conflict. The folded net batch is then committed through the
//! same single-batch feed path as [`CacheDialect::transact`].

use crate::dialect::{parse_query, Value};
use crate::engine::executor::execute_visible;
use crate::engine::{CacheDialect, CacheMode, Database, QueryOutcome, Row, ServiceError, WriteOp};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter};

/// An interactive transaction that has not yet committed.
///
/// Create one with [`CacheDialect::begin_transaction`] (or any of its
/// aliases), stage writes with [`Transaction::write`], run reads with
/// [`Transaction::query`], and finish with [`Transaction::commit`] or
/// [`Transaction::rollback`].
#[derive(Clone, Debug)]
pub struct Transaction {
    /// Frozen database state as of begin; transaction reads run against this
    /// snapshot plus the staged overlay.
    snapshot: Database,
    snapshot_generation: u64,
    /// Feed watermark observed when the transaction began, reported on outcomes.
    feed_watermark: u64,
    /// Folded staged state keyed by `(table, encoded primary key)`. The last
    /// mutation for a row wins, so repeated edits collapse to one net change.
    staged: BTreeMap<(String, String), StagedMutation>,
    /// `(table, encoded primary key)` of rows observed by transaction queries.
    read_keys: BTreeSet<(String, String)>,
    /// Monotonic fallback key for rows whose primary key cannot be resolved
    /// while staging (the commit-time validation rejects them anyway).
    invalid_key_seq: u64,
}

#[derive(Clone, Debug)]
struct StagedMutation {
    table: String,
    key: String,
    change: StagedChange,
}

#[derive(Clone, Debug)]
enum StagedChange {
    Upsert(Row),
    Delete(Value),
}

/// Errors specific to interactive transaction handling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransactionError {
    /// A row the transaction read at its snapshot was rewritten (or deleted)
    /// by another committed transaction before this one committed.
    Conflict {
        table: String,
        key: String,
        snapshot_generation: u64,
        rewritten_generation: u64,
    },
}

impl Display for TransactionError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict {
                table,
                key,
                snapshot_generation,
                rewritten_generation,
            } => write!(
                f,
                "transaction conflict: row {table}/{key} was read at snapshot generation \
                 {snapshot_generation} but rewritten at generation {rewritten_generation} \
                 before commit"
            ),
        }
    }
}

impl std::error::Error for TransactionError {}

impl Transaction {
    pub(crate) fn new(snapshot: Database, feed_watermark: u64) -> Self {
        let snapshot_generation = snapshot.generation();
        Self {
            snapshot,
            snapshot_generation,
            feed_watermark,
            staged: BTreeMap::new(),
            read_keys: BTreeSet::new(),
            invalid_key_seq: 0,
        }
    }

    /// The database generation this transaction's reads are pinned to.
    pub fn snapshot_generation(&self) -> u64 {
        self.snapshot_generation
    }

    /// Number of distinct rows currently staged (after per-row folding).
    pub fn staged_row_count(&self) -> usize {
        self.staged.len()
    }

    /// Number of distinct rows observed by this transaction's queries.
    pub fn read_row_count(&self) -> usize {
        self.read_keys.len()
    }

    /// Stages one write operation. Repeated writes to the same row fold into
    /// the latest staged state; nothing is visible outside the transaction
    /// until commit.
    pub fn write(&mut self, operation: WriteOp) {
        match operation {
            WriteOp::Upsert { table, row } => {
                let table = table.to_ascii_lowercase();
                let mut row = row;
                crate::engine::database::normalize_row(&mut row);
                let key = self
                    .snapshot
                    .table(&table)
                    .and_then(|schema| row.get(&schema.primary_key))
                    .map(Value::encode)
                    .unwrap_or_else(|| {
                        self.invalid_key_seq += 1;
                        format!("\u{0}unresolved-key-{}", self.invalid_key_seq)
                    });
                self.staged.insert(
                    (table.clone(), key.clone()),
                    StagedMutation {
                        table,
                        key,
                        change: StagedChange::Upsert(row),
                    },
                );
            }
            WriteOp::Delete { table, key } => {
                let table = table.to_ascii_lowercase();
                let encoded = key.encode();
                self.staged.insert(
                    (table.clone(), encoded.clone()),
                    StagedMutation {
                        table,
                        key: encoded,
                        change: StagedChange::Delete(key),
                    },
                );
            }
        }
    }

    /// Convenience wrapper around [`Transaction::write`] with
    /// [`WriteOp::upsert`].
    pub fn upsert(&mut self, table: impl Into<String>, row: Row) {
        self.write(WriteOp::upsert(table, row));
    }

    /// Convenience wrapper around [`Transaction::write`] with
    /// [`WriteOp::delete`].
    pub fn delete(&mut self, table: impl Into<String>, key: Value) {
        self.write(WriteOp::delete(table, key));
    }

    /// Alias for [`Transaction::write`] used by some call styles.
    pub fn push(&mut self, operation: WriteOp) {
        self.write(operation);
    }

    /// Alias for [`Transaction::write`].
    pub fn add(&mut self, operation: WriteOp) {
        self.write(operation);
    }

    /// Alias for [`Transaction::write`].
    pub fn stage(&mut self, operation: WriteOp) {
        self.write(operation);
    }

    /// Alias for [`Transaction::write`].
    pub fn apply_write(&mut self, operation: WriteOp) {
        self.write(operation);
    }

    /// Runs a parameterized SELECT inside the transaction.
    ///
    /// The query executes against the transaction's snapshot with its staged
    /// overlay applied, so it observes the transaction's own writes. The
    /// shared cache is neither consulted nor populated: transaction results
    /// can never pollute it.
    pub fn query(&mut self, sql: &str, params: &[Value]) -> Result<QueryOutcome, ServiceError> {
        self.query_with_mode(sql, params, CacheMode::Bypass)
    }

    /// Like [`Transaction::query`], but accepts a [`CacheMode`] for API
    /// compatibility with [`CacheDialect::query`]. Transaction reads always
    /// execute against the private snapshot/overlay and never touch the
    /// shared cache, so the mode does not change execution.
    pub fn query_mode(
        &mut self,
        sql: &str,
        params: &[Value],
        _mode: CacheMode,
    ) -> Result<QueryOutcome, ServiceError> {
        let query = parse_query(sql)?;
        let table = self
            .snapshot
            .table(&query.table)
            .ok_or_else(|| crate::engine::DatabaseError::UnknownTable(query.table.clone()))?;
        let primary_key = table.primary_key.clone();

        // Build the visible image: committed snapshot rows, then the folded
        // staged overlay (upsert replaces, delete removes).
        let mut merged: BTreeMap<String, Row> = table
            .visible_rows(self.snapshot_generation)
            .map(|(key, row)| (key.clone(), row.clone()))
            .collect();
        for ((table_name, _key), mutation) in &self.staged {
            if table_name != &query.table {
                continue;
            }
            match &mutation.change {
                StagedChange::Upsert(row) => {
                    merged.insert(mutation.key.clone(), row.clone());
                }
                StagedChange::Delete(_) => {
                    merged.remove(&mutation.key);
                }
            }
        }

        let execution = execute_visible(
            table,
            &query,
            params,
            merged.iter().map(|(key, row)| (key, row)),
        )?;

        // Record the identities of the rows this read actually observed so
        // commit-time optimistic validation can detect concurrent rewrites.
        for row in &execution.evidence_rows {
            if let Some(key) = row.get(&primary_key) {
                self.read_keys.insert((query.table.clone(), key.encode()));
            }
        }

        Ok(QueryOutcome {
            rows: execution.rows,
            cache_hit: false,
            cache_entry_id: None,
            snapshot_generation: self.snapshot_generation,
            feed_watermark: self.feed_watermark,
            scanned_rows: execution.scanned_rows,
            published: None,
            publish_rejection: None,
        })
    }

    /// Alias for [`Transaction::query_mode`].
    pub fn query_with_mode(
        &mut self,
        sql: &str,
        params: &[Value],
        mode: CacheMode,
    ) -> Result<QueryOutcome, ServiceError> {
        self.query_mode(sql, params, mode)
    }

    /// Runs a query and returns only the projected rows, for call styles that
    /// treat a transaction read as a plain row list.
    pub fn query_rows(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Row>, ServiceError> {
        Ok(self.query(sql, params)?.rows)
    }

    /// Validates the recorded read set against the live database. Any observed
    /// row with a version newer than this transaction's snapshot means another
    /// committed transaction rewrote it before commit.
    pub(crate) fn check_conflicts(&self, database: &Database) -> Result<(), TransactionError> {
        for (table, key) in &self.read_keys {
            if let Some(schema) = database.table(table) {
                if let Some(versions) = schema.versions.get(key) {
                    if let Some(newest) = versions
                        .iter()
                        .find(|version| version.generation > self.snapshot_generation)
                    {
                        return Err(TransactionError::Conflict {
                            table: table.clone(),
                            key: key.clone(),
                            snapshot_generation: self.snapshot_generation,
                            rewritten_generation: newest.generation,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Consumes the handle and returns the folded net operations in
    /// deterministic `(table, key)` order.
    pub(crate) fn into_net_operations(self) -> Vec<WriteOp> {
        self.staged
            .into_values()
            .map(|mutation| match mutation.change {
                StagedChange::Upsert(row) => WriteOp::Upsert {
                    table: mutation.table,
                    row,
                },
                StagedChange::Delete(key) => WriteOp::Delete {
                    table: mutation.table,
                    key,
                },
            })
            .collect()
    }

    /// Commits the transaction through the service: conflict validation,
    /// folded net apply, and exactly one contiguous change-feed batch.
    pub fn commit(
        self,
        service: &mut CacheDialect,
    ) -> Result<crate::engine::TransactionOutcome, ServiceError> {
        service.commit_transaction(self)
    }

    /// Alias for [`Transaction::commit`].
    pub fn commit_with(
        self,
        service: &mut CacheDialect,
    ) -> Result<crate::engine::TransactionOutcome, ServiceError> {
        self.commit(service)
    }

    /// Discards all staged writes and reads. The database, feed and cache are
    /// untouched; the handle is consumed.
    pub fn rollback(self) {
        // Dropping the handle releases the private snapshot and overlay.
    }

    /// Alias for [`Transaction::rollback`].
    pub fn abort(self) {
        self.rollback();
    }
}
