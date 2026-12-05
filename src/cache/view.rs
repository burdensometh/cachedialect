use crate::dialect::Dialect;

/// A pinned read snapshot. The view carries the dialect it was opened with so
/// that pre-migration (v2) views keep reading v2 entries with two-valued
/// semantics while post-migration (v3) views read v3 entries — the two
/// generations are readable side by side but never mixed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadView {
    pub generation: u64,
    pub feed_watermark: u64,
    pub dialect: Dialect,
}
