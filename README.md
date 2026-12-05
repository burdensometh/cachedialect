# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Key-only deletes

Some change sources emit deletes with only the primary key (`RowChange::delete_key`). Feeding such a batch through `CacheDialect::apply_feed_batch` (or the one-call `feed_key_delete`) first backfills the missing old image from the database's versioned table snapshot, pinned to the deleting transaction's old-read version (`batch.generation - 1`). The recovered image then goes through the same semantic classifier as a full-image delete: deleting a row outside a query's predicate or top-k frontier leaves that entry reusable instead of retiring the whole table.

Backfill never guesses across incarnations. If the snapshot versions were reclaimed (`Database::compact_before`), the key has no retained history, the pinned version is a delete tombstone, or the primary key was reused after an earlier deletion, the change stays imageless and every still-reusable entry of that table is invalidated conservatively. The saved `QueryEvidence.observed_keys` set and `dependency::classify_key_only_delete` provide the equivalent per-entry judgment when snapshot history is unavailable.

Recovery replay is idempotent: the consumer remembers applied `(sequence, transaction_id)` identities and recognizes replays (including the checkpoint's last batch via `Consumer::from_checkpoint` / `CacheDialect::save_feed_checkpoint`), while the service keeps a small replay ledger that returns the original decision summary marked duplicate. A replayed delete neither re-runs classification nor advances the feed watermark a second time, so replay cannot produce a different conclusion.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Run

```text
cargo test --all-targets
cargo run -- demo
cargo run -- workload 2000
```

`demo` prints a miss, an equivalent hit, an unread-column update that preserves the entry, and a range-entry change that invalidates it. `workload` compares cached results with an independent no-cache execution path and reports examined invalidation candidates.

## Persistent formats

`cache::persist` writes the current v2 text format atomically and reads native v1 records produced by `cache::persist::write_v1_sample`. V1 has no interval/frontier evidence, so imported records are retained for inspection but are conservatively ineligible for semantic reuse until refreshed. This prevents an old record from becoming a false hit after restart.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply, cache manifest publication, and checkpoint replacement. They are off by default and return an explicit error before or after the documented durable boundary. Author-only schedules and expected failures live outside this source tree.
