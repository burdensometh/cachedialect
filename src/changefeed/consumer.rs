use super::checkpoint::Checkpoint;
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
    /// Sequences successfully applied by this consumer instance, mapped to the
    /// transaction id that owned them. Lets recovery replay of any already
    /// applied batch be recognized as a duplicate instead of a conflict.
    applied_sequences: std::collections::BTreeMap<u64, u64>,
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
            applied_sequences: std::collections::BTreeMap::new(),
        }
    }

    /// Rebuild a consumer from a persisted checkpoint after recovery. The
    /// sequence/transaction watermark is restored; the in-memory applied set is
    /// empty, so the checkpoint's last batch is still recognized via the
    /// adjacent-sequence duplicate rule.
    pub fn from_checkpoint(checkpoint: &Checkpoint) -> Self {
        Self {
            next_sequence: checkpoint.next_sequence,
            last_generation: checkpoint.database_generation,
            last_transaction_id: checkpoint.last_transaction_id,
            fault: ConsumerFault::None,
            applied_sequences: std::collections::BTreeMap::new(),
        }
    }

    /// Serialize the current consumer watermark as a feed checkpoint.
    pub fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            version: 2,
            next_sequence: self.next_sequence,
            database_generation: self.last_generation,
            last_transaction_id: self.last_transaction_id,
        }
    }

    pub fn applied_sequence_count(&self) -> usize {
        self.applied_sequences.len()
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
            let known_replay = self
                .applied_sequences
                .get(&batch.sequence)
                .is_some_and(|transaction_id| *transaction_id == batch.transaction_id);
            let adjacent_last = batch.sequence + 1 == self.next_sequence
                && self.last_transaction_id == Some(batch.transaction_id);
            if known_replay || adjacent_last {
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
        self.applied_sequences
            .insert(batch.sequence, batch.transaction_id);
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{load_checkpoint, save_checkpoint};
    use super::*;
    use std::path::PathBuf;

    fn tmp_checkpoint(label: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "cachedialect-consumer-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn replay_same_batch_is_duplicate_and_never_advances_watermark_twice() {
        let mut consumer = Consumer::new(1);
        let mut cache = CacheStore::new();
        let first = TransactionBatch::heartbeat(1, 1);
        let report = consumer.apply(&first, &mut cache).unwrap();
        assert!(!report.duplicate);
        assert_eq!(cache.feed_watermark(), 1);

        let replay = consumer.apply(&first, &mut cache).unwrap();
        assert!(replay.duplicate);
        assert_eq!(cache.feed_watermark(), 1);
        assert_eq!(consumer.next_sequence(), 2);

        // A newer batch advances normally; replaying the older one is still
        // recognized by its (sequence, transaction_id) identity.
        let second = TransactionBatch::heartbeat(2, 2);
        consumer.apply(&second, &mut cache).unwrap();
        assert_eq!(cache.feed_watermark(), 2);
        let old_replay = consumer.apply(&first, &mut cache).unwrap();
        assert!(old_replay.duplicate);
        assert_eq!(cache.feed_watermark(), 2);
        assert_eq!(consumer.next_sequence(), 3);

        // Same sequence but a different transaction is a genuine conflict.
        let hostile = TransactionBatch {
            transaction_id: 77,
            ..first.clone()
        };
        assert!(consumer.apply(&hostile, &mut cache).is_err());
        assert_eq!(cache.feed_watermark(), 2);
    }

    #[test]
    fn checkpoint_round_trip_restores_replay_identity() {
        let mut consumer = Consumer::new(1);
        let mut cache = CacheStore::new();
        let first = TransactionBatch::heartbeat(1, 1);
        let second = TransactionBatch::heartbeat(2, 2);
        consumer.apply(&first, &mut cache).unwrap();
        consumer.apply(&second, &mut cache).unwrap();

        let path = tmp_checkpoint("checkpoint");
        save_checkpoint(&path, &consumer.checkpoint()).unwrap();
        let loaded = load_checkpoint(&path).unwrap();
        assert_eq!(loaded.next_sequence, 3);
        assert_eq!(loaded.database_generation, 2);
        assert_eq!(loaded.last_transaction_id, Some(0));

        let mut recovered = Consumer::from_checkpoint(&loaded);
        // The checkpoint's last committed batch replays as a duplicate.
        let replay = recovered.apply(&second, &mut cache).unwrap();
        assert!(replay.duplicate);
        assert_eq!(cache.feed_watermark(), 2);
        std::fs::remove_file(&path).unwrap();
    }
}
