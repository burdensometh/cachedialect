use crate::cache::CacheStats;
use crate::engine::CacheDialect;
use crate::receipt::ReceiptAudit;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditEntry {
    pub id: u64,
    pub fingerprint_hash: u64,
    pub table: String,
    pub row_count: usize,
    pub published_generation: u64,
    pub invalidated_generation: Option<u64>,
    pub feed_watermark: u64,
    pub evidence_version: u8,
    pub reusable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditSnapshot {
    pub database_generation: u64,
    pub cache_generation: u64,
    pub feed_watermark: u64,
    pub feed_safe: bool,
    pub entries: Vec<AuditEntry>,
    pub stats: CacheStats,
    /// Unified persistent receipt contract audit (all three operation kinds).
    pub receipts: ReceiptAudit,
}

pub fn audit_cache(service: &CacheDialect) -> AuditSnapshot {
    let cache = service.cache();
    let entries = cache
        .entries()
        .map(|entry| AuditEntry {
            id: entry.id,
            fingerprint_hash: entry.key.fingerprint.hash,
            table: entry.evidence.table.clone(),
            row_count: entry.rows.len(),
            published_generation: entry.published_generation,
            invalidated_generation: entry.invalidated_generation,
            feed_watermark: entry.feed_watermark,
            evidence_version: entry.evidence.version,
            reusable: entry.evidence.reusable_semantically(),
        })
        .collect();
    AuditSnapshot {
        database_generation: service.database().generation(),
        cache_generation: cache.generation(),
        feed_watermark: cache.feed_watermark(),
        feed_safe: cache.feed_safe(),
        entries,
        stats: service.stats(),
        receipts: service.receipt_audit(),
    }
}
