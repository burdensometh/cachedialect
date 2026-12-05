//! Key-only delete events and snapshot-backed evidence backfill.
//!
//! Some change sources represent deletes with just the primary key
//! ([`RowChange::delete_key`]); the feed event carries no old row image.
//! Before such a batch reaches the cache classifier, [`enrich_key_only_deletes`]
//! recovers the old image from the versioned table snapshot at the deleting
//! transaction's old-read version (`batch.generation - 1` in this engine's
//! monotonic generation scheme).
//!
//! The backfill is never guessed across incarnations: if the snapshot history
//! was reclaimed, the key is unknown, the pinned version is a tombstone, or the
//! primary key was reused, the change stays imageless and the cache layer
//! invalidates conservatively. Replaying the same batch through the consumer
//! returns a duplicate report without touching the watermark.

use super::event::{ChangeKind, RowChange, TransactionBatch};
use crate::dependency::RowImage;
use crate::dialect::Value;
use crate::engine::{Database, KeyDeleteSnapshotStatus};

/// A delete event from a change source that only provides the primary key.
///
/// `sequence` is the feed sequence (contiguity enforced by
/// [`crate::changefeed::Consumer`]); `generation` is the delete transaction's
/// commit database generation, whose old-read version is `generation - 1`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyDeleteEvent {
    pub table: String,
    pub key: Value,
    pub transaction_id: u64,
    pub sequence: u64,
    pub generation: u64,
}

impl KeyDeleteEvent {
    pub fn new(
        table: impl Into<String>,
        key: Value,
        transaction_id: u64,
        sequence: u64,
        generation: u64,
    ) -> Self {
        Self {
            table: table.into(),
            key,
            transaction_id,
            sequence,
            generation,
        }
    }

    /// The canonical encoded primary key used inside [`RowChange::key`].
    pub fn encoded_key(&self) -> String {
        self.key.encode()
    }

    /// Build the key-only [`RowChange`] for this event.
    pub fn to_row_change(&self) -> RowChange {
        RowChange::delete_key(self.table.clone(), self.encoded_key())
    }

    /// Wrap the event in a single-change feed batch.
    pub fn to_batch(&self) -> TransactionBatch {
        TransactionBatch {
            transaction_id: self.transaction_id,
            sequence: self.sequence,
            generation: self.generation,
            changes: vec![self.to_row_change()],
        }
    }
}

/// Where the evidence for a key-only delete came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyDeleteEvidence {
    /// The old row image was recovered from the exact version-pinned snapshot.
    VersionSnapshot,
    /// No version-correct image could be established; conservative
    /// invalidation is required.
    Conservative,
}

/// The per-delete outcome of evidence backfill for one key-only change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyDeleteResolution {
    pub table: String,
    /// Canonical encoded primary key.
    pub key: String,
    pub sequence: u64,
    pub transaction_id: u64,
    pub commit_generation: u64,
    /// The old-read version the backfilled image was pinned to.
    pub old_read_generation: u64,
    pub evidence: KeyDeleteEvidence,
    /// Generation of the exact retained row version used, when known.
    pub resolved_generation: Option<u64>,
    /// Machine-readable/source reason for the conservative fallback.
    pub reason: Option<&'static str>,
    /// The backfilled old image when [`KeyDeleteEvidence::VersionSnapshot`].
    pub old_image: Option<RowImage>,
}

/// Summary of backfill decisions for one feed batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeleteEnrichment {
    pub resolutions: Vec<KeyDeleteResolution>,
}

impl DeleteEnrichment {
    /// Number of key-only deletes given a version-pinned old image.
    pub fn attached_images(&self) -> usize {
        self.resolutions
            .iter()
            .filter(|r| r.evidence == KeyDeleteEvidence::VersionSnapshot)
            .count()
    }

    /// Number of key-only deletes that must be handled conservatively.
    pub fn conservative(&self) -> usize {
        self.resolutions
            .iter()
            .filter(|r| r.evidence == KeyDeleteEvidence::Conservative)
            .count()
    }

    pub fn resolution_for_key(&self, key: &str) -> Option<&KeyDeleteResolution> {
        self.resolutions.iter().find(|r| r.key == key)
    }
}

/// Backfill every key-only delete in `batch` from `database`'s versioned
/// snapshot. Successfully resolved changes gain their old row image (and their
/// full changed-column set); unresolved changes remain imageless so the
/// existing conservative classification applies.
///
/// This is deterministic and read-only with respect to the database and the
/// cache; replaying the same batch therefore yields the same resolutions.
pub fn enrich_key_only_deletes(
    batch: &mut TransactionBatch,
    database: &Database,
) -> DeleteEnrichment {
    let mut resolutions = Vec::new();
    for change in batch.changes.iter_mut() {
        if change.kind != ChangeKind::Delete || change.old.is_some() || change.new.is_some() {
            continue;
        }
        // The dialect and catalog use lowercase identifiers; normalize so the
        // cache classifier's table comparison matches query evidence.
        change.table = change.table.to_ascii_lowercase();
        let snapshot =
            match database.resolve_key_delete(&change.table, &change.key, batch.generation, None) {
                Ok(snapshot) => snapshot,
                Err(_) => {
                    resolutions.push(KeyDeleteResolution {
                        table: change.table.clone(),
                        key: change.key.clone(),
                        sequence: batch.sequence,
                        transaction_id: batch.transaction_id,
                        commit_generation: batch.generation,
                        old_read_generation: batch.generation.saturating_sub(1),
                        evidence: KeyDeleteEvidence::Conservative,
                        resolved_generation: None,
                        reason: Some("snapshot lookup failed for table"),
                        old_image: None,
                    });
                    continue;
                }
            };

        let (evidence, reason, old_image, resolved_generation) =
            match snapshot.trustworthy_old_image() {
                Some(old) => {
                    change.old = Some(old.clone());
                    change.changed_columns = old.keys().cloned().collect();
                    let resolved_generation = match snapshot.status {
                        KeyDeleteSnapshotStatus::ExactOldVersion {
                            resolved_generation,
                        } => Some(resolved_generation),
                        _ => None,
                    };
                    (
                        KeyDeleteEvidence::VersionSnapshot,
                        None,
                        Some(old.clone()),
                        resolved_generation,
                    )
                }
                None => (
                    KeyDeleteEvidence::Conservative,
                    Some(conservative_reason(&snapshot.status)),
                    None,
                    match snapshot.status {
                        KeyDeleteSnapshotStatus::TombstoneAtRead {
                            resolved_generation,
                        }
                        | KeyDeleteSnapshotStatus::KeyReused {
                            resolved_generation,
                        }
                        | KeyDeleteSnapshotStatus::KeyIdentityMismatch {
                            resolved_generation,
                        } => Some(resolved_generation),
                        _ => None,
                    },
                ),
            };

        resolutions.push(KeyDeleteResolution {
            table: snapshot.table,
            key: snapshot.key,
            sequence: batch.sequence,
            transaction_id: batch.transaction_id,
            commit_generation: snapshot.commit_generation,
            old_read_generation: snapshot.old_read_generation,
            evidence,
            resolved_generation,
            reason,
            old_image,
        });
    }
    DeleteEnrichment { resolutions }
}

fn conservative_reason(status: &KeyDeleteSnapshotStatus) -> &'static str {
    match status {
        KeyDeleteSnapshotStatus::SnapshotReclaimed => {
            "pre-commit table snapshot version was reclaimed"
        }
        KeyDeleteSnapshotStatus::UnknownKey => "primary key absent from table snapshot history",
        KeyDeleteSnapshotStatus::TombstoneAtRead { .. } => {
            "old-read snapshot version is a delete tombstone"
        }
        KeyDeleteSnapshotStatus::KeyReused { .. } => {
            "primary key was reused by a later row incarnation"
        }
        KeyDeleteSnapshotStatus::KeyIdentityMismatch { .. } => {
            "event key does not match the snapshot row primary key"
        }
        KeyDeleteSnapshotStatus::ExactOldVersion { .. } => {
            "resolved snapshot image unexpectedly missing"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_delete_event_round_trips_encoded_key() {
        let event = KeyDeleteEvent::new("Users", Value::Int(7), 3, 9, 12);
        assert_eq!(event.encoded_key(), "i:7");
        let batch = event.to_batch();
        assert_eq!(batch.sequence, 9);
        assert_eq!(batch.generation, 12);
        assert_eq!(batch.changes.len(), 1);
        let change = &batch.changes[0];
        assert_eq!(change.table, "Users");
        assert_eq!(change.key, "i:7");
        assert_eq!(change.kind, ChangeKind::Delete);
        assert!(change.old.is_none() && change.new.is_none());
    }
}
