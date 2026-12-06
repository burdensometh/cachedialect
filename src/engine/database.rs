use super::model::{Column, Row, RowVersion, Table, WriteOp};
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

    /// Applies the folded net result of an interactive transaction.
    ///
    /// The caller has already collapsed every staged mutation of a row into a
    /// single operation, so each `(table, key)` appears at most once. The old
    /// image used for each `RowChange` is the committed image at the commit
    /// boundary (not the transaction snapshot): this is the folded change from
    /// before commit to after commit. A net upsert whose canonical image equals
    /// the current committed row (an edit that was undone, or a same-value
    /// write) is dropped entirely: no row version and no feed change is emitted.
    pub fn apply_net(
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
                    let table = table.to_ascii_lowercase();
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
                    let current = schema.visible_row(&key, self.generation).cloned();
                    if let Some(old) = &current {
                        if canonical_image(schema, old) == canonical_image(schema, &row) {
                            continue;
                        }
                    }
                    let change = match current {
                        Some(old) => {
                            RowChange::update(table.clone(), key.clone(), old, row.clone())
                        }
                        None => RowChange::insert(table.clone(), key.clone(), row.clone()),
                    };
                    prepared.push((table, key, Some(row), change));
                }
                WriteOp::Delete { table, key } => {
                    let table = table.to_ascii_lowercase();
                    let encoded = key.encode();
                    let schema = self
                        .tables
                        .get(&table)
                        .ok_or_else(|| DatabaseError::UnknownTable(table.clone()))?;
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
}

/// Returns a complete row image with every schema column present. Missing
/// nullable columns and explicit `NULL` values compare equal, so a folded
/// edit that leaves the effective row unchanged is recognized as a net no-op.
fn canonical_image(table: &Table, row: &Row) -> Row {
    table
        .columns
        .iter()
        .map(|(name, _column)| (name.clone(), row.get(name).cloned().unwrap_or(Value::Null)))
        .collect()
}

pub(crate) fn normalize_row(row: &mut Row) {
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
