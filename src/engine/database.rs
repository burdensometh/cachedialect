use super::model::{
    Column, KeyDeleteSnapshot, KeyDeleteSnapshotStatus, Row, RowVersion, Table, WriteOp,
};
use crate::changefeed::{RowChange, TransactionBatch};
use crate::dialect::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DatabaseError {
    TableExists(String),
    UnknownTable(String),
    InvalidSchema(String),
    InvalidRow(String),
    MissingRow { table: String, key: String },
    DuplicateOperation { table: String, key: String },
}

impl Display for DatabaseError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TableExists(v) => write!(f, "table already exists: {v}"),
            Self::UnknownTable(v) => write!(f, "unknown table: {v}"),
            Self::InvalidSchema(v) => write!(f, "invalid schema: {v}"),
            Self::InvalidRow(v) => write!(f, "invalid row: {v}"),
            Self::MissingRow { table, key } => write!(f, "row {key} does not exist in {table}"),
            Self::DuplicateOperation { table, key } => {
                write!(f, "transaction changes {table}/{key} more than once")
            }
        }
    }
}

impl std::error::Error for DatabaseError {}

#[derive(Clone, Debug, Default)]
pub struct Database {
    tables: BTreeMap<String, Table>,
    generation: u64,
}

impl Database {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn table(&self, name: &str) -> Option<&Table> {
        self.tables.get(&name.to_ascii_lowercase())
    }

    pub fn create_table(
        &mut self,
        name: impl Into<String>,
        primary_key: impl Into<String>,
        columns: Vec<Column>,
    ) -> Result<(), DatabaseError> {
        let name = name.into().to_ascii_lowercase();
        let primary_key = primary_key.into().to_ascii_lowercase();
        if self.tables.contains_key(&name) {
            return Err(DatabaseError::TableExists(name));
        }
        let columns = columns
            .into_iter()
            .map(|v| (v.name.clone(), v))
            .collect::<BTreeMap<_, _>>();
        let pk = columns
            .get(&primary_key)
            .ok_or_else(|| DatabaseError::InvalidSchema("primary key is not a column".into()))?;
        if pk.nullable {
            return Err(DatabaseError::InvalidSchema(
                "primary key cannot be nullable".into(),
            ));
        }
        self.tables.insert(
            name.clone(),
            Table {
                name,
                primary_key,
                columns,
                versions: BTreeMap::new(),
            },
        );
        Ok(())
    }

    pub fn apply(
        &mut self,
        transaction_id: u64,
        sequence: u64,
        operations: Vec<WriteOp>,
    ) -> Result<TransactionBatch, DatabaseError> {
        let generation = self.generation + 1;
        let mut prepared = Vec::new();
        let mut touched = BTreeSet::new();
        for operation in operations {
            match operation {
                WriteOp::Upsert { table, mut row } => {
                    normalize_row(&mut row);
                    let schema = self
                        .tables
                        .get(&table)
                        .ok_or_else(|| DatabaseError::UnknownTable(table.clone()))?;
                    validate_row(schema, &row)?;
                    let key = row
                        .get(&schema.primary_key)
                        .expect("validated key")
                        .encode();
                    if !touched.insert((table.clone(), key.clone())) {
                        return Err(DatabaseError::DuplicateOperation { table, key });
                    }
                    let old = schema.visible_row(&key, self.generation).cloned();
                    let change = if let Some(old) = old {
                        RowChange::update(table.clone(), key.clone(), old, row.clone())
                    } else {
                        RowChange::insert(table.clone(), key.clone(), row.clone())
                    };
                    prepared.push((table, key, Some(row), change));
                }
                WriteOp::Delete { table, key } => {
                    let schema = self
                        .tables
                        .get(&table)
                        .ok_or_else(|| DatabaseError::UnknownTable(table.clone()))?;
                    let encoded = key.encode();
                    if !touched.insert((table.clone(), encoded.clone())) {
                        return Err(DatabaseError::DuplicateOperation {
                            table,
                            key: encoded,
                        });
                    }
                    let old = schema
                        .visible_row(&encoded, self.generation)
                        .cloned()
                        .ok_or_else(|| DatabaseError::MissingRow {
                            table: table.clone(),
                            key: encoded.clone(),
                        })?;
                    let change = RowChange::delete(table.clone(), encoded.clone(), old);
                    prepared.push((table, encoded, None, change));
                }
            }
        }
        let mut changes = Vec::new();
        for (table, key, value, change) in prepared {
            self.tables
                .get_mut(&table)
                .expect("prepared table")
                .versions
                .entry(key)
                .or_default()
                .push(RowVersion { generation, value });
            changes.push(change);
        }
        self.generation = generation;
        Ok(TransactionBatch {
            transaction_id,
            sequence,
            generation,
            changes,
        })
    }

    pub fn compact_before(&mut self, oldest_generation: u64) -> usize {
        let mut removed = 0;
        for table in self.tables.values_mut() {
            for versions in table.versions.values_mut() {
                let keep_index = versions
                    .iter()
                    .rposition(|v| v.generation <= oldest_generation)
                    .unwrap_or(0);
                if keep_index > 0 {
                    versions.drain(0..keep_index);
                    removed += keep_index;
                }
            }
        }
        removed
    }

    /// Resolve the old row image of a change-source delete that only carries a
    /// primary key.
    ///
    /// The backfill is pinned to the deleting transaction's old-read version:
    /// when `old_read_generation` is `None` the commit batch stamps
    /// `commit_generation` (the post-commit generation produced by
    /// [`Database::apply`]), so the old-read pin is `commit_generation - 1`.
    ///
    /// The resolver never guesses across incarnations: a reclaimed history, a
    /// missing key, a tombstone at the pin, or a reused primary key produces a
    /// non-`ExactOldVersion` snapshot so the caller can invalidate
    /// conservatively. When the strict pin has no retained version (some feed
    /// sources stamp the old-read generation directly), a single fallback
    /// lookup at `commit_generation` is accepted only if it selects a live row
    /// with a matching primary key and no reuse marker.
    pub fn resolve_key_delete(
        &self,
        table: &str,
        key: &str,
        commit_generation: u64,
        old_read_generation: Option<u64>,
    ) -> Result<KeyDeleteSnapshot, DatabaseError> {
        let table_name = table.to_ascii_lowercase();
        let canonical = Value::decode(key)
            .map(|value| value.encode())
            .unwrap_or_else(|| key.to_string());
        let Some(schema) = self.tables.get(&table_name) else {
            return Err(DatabaseError::UnknownTable(table_name));
        };
        let pin = old_read_generation.unwrap_or_else(|| commit_generation.saturating_sub(1));
        let snapshot = self.resolve_at(schema, &canonical, commit_generation, pin);
        if old_read_generation.is_none()
            && snapshot.status == KeyDeleteSnapshotStatus::SnapshotReclaimed
        {
            // Compaction or a source that stamps the read generation itself:
            // try the commit generation as the pin before giving up.
            Ok(self.resolve_at(schema, &canonical, commit_generation, commit_generation))
        } else {
            Ok(snapshot)
        }
    }

    fn resolve_at(
        &self,
        schema: &Table,
        canonical_key: &str,
        commit_generation: u64,
        pin: u64,
    ) -> KeyDeleteSnapshot {
        let base = KeyDeleteSnapshot {
            table: schema.name.clone(),
            key: canonical_key.to_string(),
            commit_generation,
            old_read_generation: pin,
            status: KeyDeleteSnapshotStatus::UnknownKey,
            old: None,
        };
        let Some(chain) = schema.versions.get(canonical_key) else {
            return base;
        };
        let Some(index) = chain.iter().rposition(|version| version.generation <= pin) else {
            return KeyDeleteSnapshot {
                status: KeyDeleteSnapshotStatus::SnapshotReclaimed,
                ..base
            };
        };
        let selected = &chain[index];
        match &selected.value {
            None => KeyDeleteSnapshot {
                status: KeyDeleteSnapshotStatus::TombstoneAtRead {
                    resolved_generation: selected.generation,
                },
                ..base
            },
            Some(row) => {
                let pk_matches = row
                    .get(&schema.primary_key)
                    .map(|value| value.encode() == canonical_key)
                    .unwrap_or(false);
                if !pk_matches {
                    return KeyDeleteSnapshot {
                        status: KeyDeleteSnapshotStatus::KeyIdentityMismatch {
                            resolved_generation: selected.generation,
                        },
                        ..base
                    };
                }
                // A tombstone earlier in the retained prefix means this live
                // incarnation reuses a primary key that was deleted before.
                let reused = chain[..index].iter().any(|version| version.value.is_none());
                if reused {
                    return KeyDeleteSnapshot {
                        status: KeyDeleteSnapshotStatus::KeyReused {
                            resolved_generation: selected.generation,
                        },
                        ..base
                    };
                }
                KeyDeleteSnapshot {
                    status: KeyDeleteSnapshotStatus::ExactOldVersion {
                        resolved_generation: selected.generation,
                    },
                    old: Some(row.clone()),
                    ..base
                }
            }
        }
    }
}

fn normalize_row(row: &mut Row) {
    let old = std::mem::take(row);
    row.extend(old.into_iter().map(|(k, v)| (k.to_ascii_lowercase(), v)));
}

fn validate_row(table: &Table, row: &Row) -> Result<(), DatabaseError> {
    for column in row.keys() {
        if !table.columns.contains_key(column) {
            return Err(DatabaseError::InvalidRow(format!(
                "unknown column {}.{}",
                table.name, column
            )));
        }
    }
    for column in table.columns.values() {
        match row.get(&column.name) {
            None if !column.nullable => {
                return Err(DatabaseError::InvalidRow(format!(
                    "missing non-null column {}",
                    column.name
                )))
            }
            Some(Value::Null) if !column.nullable => {
                return Err(DatabaseError::InvalidRow(format!(
                    "column {} is not nullable",
                    column.name
                )))
            }
            Some(value) if !column.kind.accepts(value) => {
                return Err(DatabaseError::InvalidRow(format!(
                    "column {} expects {:?}, got {}",
                    column.name,
                    column.kind,
                    value.kind()
                )))
            }
            _ => {}
        }
    }
    Ok(())
}
