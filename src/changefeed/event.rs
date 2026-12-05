use crate::dependency::RowImage;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    Insert,
    Update,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowChange {
    pub table: String,
    pub key: String,
    pub kind: ChangeKind,
    pub old: Option<RowImage>,
    pub new: Option<RowImage>,
    pub changed_columns: BTreeSet<String>,
}

impl RowChange {
    pub fn insert(table: impl Into<String>, key: impl Into<String>, row: RowImage) -> Self {
        let changed_columns = row.keys().cloned().collect();
        Self {
            table: table.into(),
            key: key.into(),
            kind: ChangeKind::Insert,
            old: None,
            new: Some(row),
            changed_columns,
        }
    }

    pub fn delete(table: impl Into<String>, key: impl Into<String>, row: RowImage) -> Self {
        let changed_columns = row.keys().cloned().collect();
        Self {
            table: table.into(),
            key: key.into(),
            kind: ChangeKind::Delete,
            old: Some(row),
            new: None,
            changed_columns,
        }
    }

    /// A delete from a change source that supplies only the primary key.
    /// The missing old image is backfilled from the transaction's old-read
    /// table snapshot before cache classification.
    pub fn delete_key(table: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            key: key.into(),
            kind: ChangeKind::Delete,
            old: None,
            new: None,
            changed_columns: BTreeSet::new(),
        }
    }

    pub fn update(
        table: impl Into<String>,
        key: impl Into<String>,
        old: RowImage,
        new: RowImage,
    ) -> Self {
        let changed_columns = old
            .keys()
            .chain(new.keys())
            .filter(|column| old.get(*column) != new.get(*column))
            .cloned()
            .collect();
        Self {
            table: table.into(),
            key: key.into(),
            kind: ChangeKind::Update,
            old: Some(old),
            new: Some(new),
            changed_columns,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransactionBatch {
    pub transaction_id: u64,
    pub sequence: u64,
    pub generation: u64,
    pub changes: Vec<RowChange>,
}

impl TransactionBatch {
    pub fn heartbeat(sequence: u64, generation: u64) -> Self {
        Self {
            transaction_id: 0,
            sequence,
            generation,
            changes: Vec::new(),
        }
    }
}
