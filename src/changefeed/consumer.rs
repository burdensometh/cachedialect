use super::event::TransactionBatch;
use crate::cache::{CacheError, CacheStore};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConsumerFault {
    #[default]
    None,
    BeforeBatch,
    AfterFirstChange,
    BeforeCheckpoint,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsumerError {
    Gap { expected: u64, observed: u64 },
    DuplicateConflict { sequence: u64, transaction_id: u64 },
    Cache(CacheError),
    Injected(&'static str),
}

impl Display for ConsumerError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ConsumerError::Gap { expected, observed } => write!(f, "change feed gap: expected {expected}, got {observed}"),
            ConsumerError::DuplicateConflict { sequence, transaction_id } => write!(f, "sequence {sequence} was already assigned to another transaction, got {transaction_id}"),
            ConsumerError::Cache(e) => Display::fmt(e, f),
            ConsumerError::Injected(stage) => write!(f, "injected consumer failure at {stage}"),
        }
    }
}

impl std::error::Error for ConsumerError {}
impl From<CacheError> for ConsumerError {
    fn from(value: CacheError) -> Self {
        Self::Cache(value)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ApplyReport {
    pub sequence: u64,
    pub generation: u64,
    pub examined_decisions: usize,
    pub invalidated_entries: BTreeSet<u64>,
    pub ignored_entries: BTreeSet<u64>,
    pub duplicate: bool,
}

#[derive(Clone, Debug)]
pub struct Consumer {
    next_sequence: u64,
    last_generation: u64,
    last_transaction_id: Option<u64>,
    fault: ConsumerFault,
}

impl Default for Consumer {
    fn default() -> Self {
        Self::new(1)
    }
}

impl Consumer {
    pub fn new(next_sequence: u64) -> Self {
        Self {
            next_sequence,
            last_generation: 0,
            last_transaction_id: None,
            fault: ConsumerFault::None,
        }
    }

    pub fn set_fault(&mut self, fault: ConsumerFault) {
        self.fault = fault;
    }
    pub fn next_sequence(&self) -> u64 {
        self.next_sequence
    }
    pub fn last_generation(&self) -> u64 {
        self.last_generation
    }

    pub fn apply(
        &mut self,
        batch: &TransactionBatch,
        cache: &mut CacheStore,
    ) -> Result<ApplyReport, ConsumerError> {
        if batch.sequence < self.next_sequence {
            if batch.sequence + 1 == self.next_sequence
                && self.last_transaction_id == Some(batch.transaction_id)
            {
                return Ok(ApplyReport {
                    sequence: batch.sequence,
                    generation: batch.generation,
                    duplicate: true,
                    ..ApplyReport::default()
                });
            }
            return Err(ConsumerError::DuplicateConflict {
                sequence: batch.sequence,
                transaction_id: batch.transaction_id,
            });
        }
        if batch.sequence > self.next_sequence {
            let error = cache.mark_feed_gap(self.next_sequence, batch.sequence);
            return Err(match error {
                CacheError::UnsafeFeed { expected, observed } => ConsumerError::Gap {
                    expected,
                    observed: batch.sequence.max(observed),
                },
                other => ConsumerError::Cache(other),
            });
        }
        if self.fault == ConsumerFault::BeforeBatch {
            return Err(ConsumerError::Injected("before-batch"));
        }

        let backup = cache.clone();
        let mut report = ApplyReport {
            sequence: batch.sequence,
            generation: batch.generation,
            ..ApplyReport::default()
        };
        for (index, change) in batch.changes.iter().enumerate() {
            match cache.apply_change(
                &change.table,
                change.old.as_ref(),
                change.new.as_ref(),
                &change.changed_columns,
                batch.generation,
                batch.sequence,
            ) {
                Ok(decisions) => {
                    for (entry, impact) in decisions {
                        report.examined_decisions += 1;
                        if impact.invalidates() {
                            report.invalidated_entries.insert(entry);
                        } else {
                            report.ignored_entries.insert(entry);
                        }
                    }
                }
                Err(error) => {
                    *cache = backup;
                    return Err(ConsumerError::Cache(error));
                }
            }
            if index == 0 && self.fault == ConsumerFault::AfterFirstChange {
                *cache = backup;
                return Err(ConsumerError::Injected("after-first-change"));
            }
        }
        if batch.changes.is_empty() {
            cache.advance_generation_without_change(batch.generation, batch.sequence);
        }
        if self.fault == ConsumerFault::BeforeCheckpoint {
            *cache = backup;
            return Err(ConsumerError::Injected("before-checkpoint"));
        }
        self.next_sequence += 1;
        self.last_generation = batch.generation;
        self.last_transaction_id = Some(batch.transaction_id);
        Ok(report)
    }
}
