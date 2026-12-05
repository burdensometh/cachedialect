# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Disjunctive candidate narrowing

Predicates are summarized into disjunctive normal form: each `OR` term becomes a conjunctive branch of per-column intervals, and a change is examined only when its old *or* new row image can satisfy some branch. This narrows the invalidation candidate set for predicates such as `region = 'east' OR balance BETWEEN 10 AND 20`, correctly covering a row entering either branch, leaving its branch, moving from one branch to the other, and changes that satisfy neither. The summary is a deliberate over-approximation. Any shape without an interval representation (`!=`, multi-value `IN`, `IS [NOT] NULL`) marks the summary incomplete and every change stays a candidate; NULL values, missing row images, and type-incomparable columns fail open as well, as do imported v1 records and entries carrying a top-k frontier. A differential oracle re-evaluates the full predicate for each filtered decision and asserts that pruning never removes a matching change.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Run

```text
cargo test --all-targets
cargo run -- demo
cargo run -- workload 2000
cargo run -- disjunction 2000
```

`demo` prints a miss, an equivalent hit, an unread-column update that preserves the entry, and a range-entry change that invalidates it. `workload` compares cached results with an independent no-cache execution path and reports examined invalidation candidates. `disjunction` drives an `OR`-predicate workload and reports the differential-audit tallies (decisions checked, decisions filtered, and any soundness violations, which must stay zero).

## Persistent formats

`cache::persist` writes the current v2 text format atomically and reads native v1 records produced by `cache::persist::write_v1_sample`. V1 has no interval/frontier evidence, so imported records are retained for inspection but are conservatively ineligible for semantic reuse until refreshed. This prevents an old record from becoming a false hit after restart.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply, cache manifest publication, and checkpoint replacement. They are off by default and return an explicit error before or after the documented durable boundary. Author-only schedules and expected failures live outside this source tree.
