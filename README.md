# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `IS [NOT] DISTINCT FROM`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Dialects and NULL semantics

Predicates are evaluated under an explicit dialect. Dialect v2 is the frozen two-valued baseline. Dialect v3 evaluates NULL comparisons with explicit three-valued logic (`TRUE`/`FALSE`/`UNKNOWN`): a row enters a `WHERE` result only when the predicate is `TRUE`, and `IS [NOT] DISTINCT FROM` provides the NULL-safe (in)equality that never yields `UNKNOWN`.

Fingerprints never mix across dialects: the dialect version is part of the cache key, so a v3 fingerprint can never hit a v2 entry or vice versa. Within one dialect, synonymous NULL predicates still merge — `IS DISTINCT FROM NULL` canonicalizes to `IS NOT NULL` and `IS NOT DISTINCT FROM NULL` to `IS NULL`, so they share one cache entry.

A store holding v2 entries migrates to v3 in place. `begin_dialect_migration` keeps both generations readable side by side: read views opened before the migration keep their v2 fingerprints and two-valued semantics, new reads use v3. A row change invalidates both sets of entries, each under its own recorded semantics. `backfill_dialect` installs a v3 twin per v2 entry — atomically per key and idempotently across failures, so a failed backfill never leaves a half-migrated key and re-running it converges. `complete_dialect_migration` drops the v2 generation only after the backfill is complete and no legacy read view still references it; `clear_retired_before` never collects a v2 generation pinned by an open legacy view. `CacheDialect::with_dialect(Dialect::V2)` starts a service on the old dialect to reproduce pre-migration stores.

## Run

```text
cargo test --all-targets
cargo run -- demo
cargo run -- workload 2000
```

`demo` prints a miss, an equivalent hit, an unread-column update that preserves the entry, and a range-entry change that invalidates it. `workload` compares cached results with an independent no-cache execution path and reports examined invalidation candidates.

## Persistent formats

`cache::persist` writes the current v3 text format atomically (each entry records its fingerprint dialect version) and reads native v1 and v2 records. V1 has no interval/frontier evidence, so imported records are retained for inspection but are conservatively ineligible for semantic reuse until refreshed. This prevents an old record from becoming a false hit after restart.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply, cache manifest publication, checkpoint replacement, and dialect backfill. They are off by default and return an explicit error before or after the documented durable boundary. Author-only schedules and expected failures live outside this source tree.
