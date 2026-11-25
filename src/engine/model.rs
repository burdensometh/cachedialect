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
