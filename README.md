# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Business-day context

Predicates may also use `business_day(created_at)` on an integer timestamp column and the `current_business_day` literal. Both are interpreted in the **session timezone** against a **versioned business calendar** (weekend rule plus holiday set); a timestamp's business day is its local calendar day, rolled forward to the next business day. The engine never assumes a server-default timezone: business-day queries are rejected until the session sets one explicitly.

The interpretation context travels with every artifact so that identical SQL and parameters only hit when the whole interpretation matches:

- The cache key carries the session timezone and calendar version alongside the fingerprint and bound values. Queries outside the business-day surface are indifferent to all three.
- A read view captures the timezone, calendar version, and clock when it opens. After the clock crosses midnight, new queries resolve `current_business_day` to the new business day, while reads that already started keep their original interpretation.
- `update_calendar` publishes a new calendar version. Only results referencing the calendar re-execute; unrelated cached results stay valid, and previously opened read views keep the version they captured. Old versions are retained for those views.
- Query evidence stores a snapshot of the calendar rules, so change classification re-evaluates old and new row images under the same interpretation the original execution used.

## Run

```text
cargo test --all-targets
cargo run -- demo
cargo run -- workload 2000
```

`demo` prints a miss, an equivalent hit, an unread-column update that preserves the entry, and a range-entry change that invalidates it. `workload` compares cached results with an independent no-cache execution path and reports examined invalidation candidates.

## Persistent formats

`cache::persist` writes the current v3 text format atomically and reads native v1 records produced by `cache::persist::write_v1_sample` as well as v2 records. V3 records the business-day context (timezone and calendar version) of each key; v1 and v2 records carry none. Imported records have no interval/frontier evidence and no executable day context, so they are retained for inspection but are conservatively ineligible for semantic reuse until refreshed: a reopened record re-executes against the database rather than borrowing any default interpretation. This prevents an old record from becoming a false hit after restart.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply, cache manifest publication, and checkpoint replacement. They are off by default and return an explicit error before or after the documented durable boundary. Author-only schedules and expected failures live outside this source tree.
