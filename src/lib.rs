//! CacheDialect is an embedded relational query cache whose invalidation
//! decisions are based on query meaning rather than table-wide timestamps.
//!
//! The crate deliberately uses only the Rust standard library so the frozen
//! baseline can be rebuilt in an isolated container without a package mirror.

pub mod cache;
pub mod changefeed;
pub mod dependency;
pub mod dialect;
pub mod engine;
pub mod oracle;

pub use changefeed::{
    enrich_key_only_deletes, DeleteEnrichment, KeyDeleteEvent, KeyDeleteEvidence,
    KeyDeleteResolution,
};
pub use engine::{CacheDialect, CacheMode, QueryOutcome, ServiceError};
