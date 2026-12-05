use crate::dialect::Value;
use std::collections::BTreeMap;

pub type Row = BTreeMap<String, Value>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Bool,
    Int,
    Text,
}

impl ColumnType {
    pub fn accepts(self, value: &Value) -> bool {
        matches!(value, Value::Null)
            || matches!(
                (self, value),
                (ColumnType::Bool, Value::Bool(_))
                    | (ColumnType::Int, Value::Int(_))
                    | (ColumnType::Text, Value::Text(_))
            )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: ColumnType,
    pub nullable: bool,
}

impl Column {
    pub fn new(name: impl Into<String>, kind: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.into().to_ascii_lowercase(),
            kind,
            nullable,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowVersion {
    pub generation: u64,
    pub value: Option<Row>,
}

#[derive(Clone, Debug)]
pub struct Table {
    pub name: String,
    pub primary_key: String,
    pub columns: BTreeMap<String, Column>,
    pub versions: BTreeMap<String, Vec<RowVersion>>,
}

impl Table {
    pub fn visible_row(&self, key: &str, generation: u64) -> Option<&Row> {
        self.versions
            .get(key)?
            .iter()
            .rev()
            .find(|v| v.generation <= generation)?
            .value
            .as_ref()
    }

    pub fn visible_rows(&self, generation: u64) -> impl Iterator<Item = (&String, &Row)> {
        self.versions.iter().filter_map(move |(key, versions)| {
            versions
                .iter()
                .rev()
                .find(|v| v.generation <= generation)
                .and_then(|v| v.value.as_ref())
                .map(|row| (key, row))
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOp {
    Upsert { table: String, row: Row },
    Delete { table: String, key: Value },
}

impl WriteOp {
    pub fn upsert(table: impl Into<String>, row: Row) -> Self {
        Self::Upsert {
            table: table.into().to_ascii_lowercase(),
            row,
        }
    }
    pub fn delete(table: impl Into<String>, key: Value) -> Self {
        Self::Delete {
            table: table.into().to_ascii_lowercase(),
            key,
        }
    }
}

/// Why a key-only delete could (or could not) be backfilled from the
/// versioned table snapshot at the deleting transaction's old-read version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyDeleteSnapshotStatus {
    /// The exact live row visible at the pinned old-read generation was found.
    ExactOldVersion { resolved_generation: u64 },
    /// No retained version is at or before the old-read pin; history was
    /// reclaimed (or the event predates every retained version).
    SnapshotReclaimed,
    /// The key has no version chain at all in this table.
    UnknownKey,
    /// The version visible at the old-read pin is a delete tombstone, so the
    /// key was already absent when the deleting transaction read the table.
    TombstoneAtRead { resolved_generation: u64 },
    /// The same primary key names more than one live incarnation (a deletion
    /// followed by a re-insert); key identity alone is ambiguous.
    KeyReused { resolved_generation: u64 },
    /// The row selected at the pin carries a primary-key value whose encoding
    /// does not match the event key.
    KeyIdentityMismatch { resolved_generation: u64 },
}

/// Result of resolving a key-only delete against the pre-commit table snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyDeleteSnapshot {
    pub table: String,
    /// Canonical encoded primary key (`Value::encode`).
    pub key: String,
    /// Generation stamped on the delete transaction's commit batch.
    pub commit_generation: u64,
    /// The version at which the deleting transaction read the table.
    pub old_read_generation: u64,
    pub status: KeyDeleteSnapshotStatus,
    /// The old row image when [`KeyDeleteSnapshotStatus::ExactOldVersion`].
    pub old: Option<Row>,
}

impl KeyDeleteSnapshot {
    /// The version-correct old image, or `None` when conservative handling is
    /// required (reclaimed snapshot, reused key, tombstone, identity mismatch).
    pub fn trustworthy_old_image(&self) -> Option<&Row> {
        match self.status {
            KeyDeleteSnapshotStatus::ExactOldVersion { .. } => self.old.as_ref(),
            _ => None,
        }
    }

    pub fn conservative_fallback(&self) -> bool {
        self.trustworthy_old_image().is_none()
    }
}
