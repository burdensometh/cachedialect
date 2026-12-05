# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Aggregate caching

`SELECT` projections may also be `COUNT(*)`, `COUNT(column)`, or `SUM(column)` combined with a `GROUP BY` clause, as in `SELECT region, COUNT(*), SUM(balance) FROM accounts GROUP BY region`. An optional `WHERE` filters rows before grouping; `ORDER BY`, `LIMIT`, and `SELECT *` are rejected for aggregate queries, and projected plain columns must appear in `GROUP BY`. Output rows are sorted by group key, `NULL` amounts count toward `COUNT(*)` but never toward `SUM`, and a group whose amounts are all `NULL` sums to `NULL`.

Each group's aggregates are cached as their own entry under a per-query manifest of live groups. An insert, delete, or update invalidates only the groups its row images belong to: a row that moves between groups retires the old group and the new one, while every other group keeps its cached entry. A row entering a brand-new group is recorded in the manifest so the next reader recomputes just that group, and a group whose last row leaves disappears from the result. Updates that touch only columns the aggregate does not read leave every group entry valid. All of this is generation-versioned like detail entries: a fixed read view keeps seeing the original aggregates, and a new reader always composes entries visible at its own generation, never a mix of two. Detail (non-aggregate) queries keep the invalidation rules described above unchanged.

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
