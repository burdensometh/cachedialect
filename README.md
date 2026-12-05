# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals, positional placeholders such as `$1`, or explicit casts such as `CAST('18' AS INT)` (targets: `INT`/`INTEGER` and `TEXT`). Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable structural fingerprint; the canonical bound values complete the cache key.

## Value canonicalization

The fingerprint describes the query shape only — every condition value position canonicalizes to `?` — while the bound key carries the canonical values. One integer condition therefore keeps a single cache identity no matter how the client spells the value: a bound integer, a literal integer, a safely narrowable text (`'18'`, bound or literal), or an explicit `CAST(... AS INT)` all map to the same fingerprint and bound key when the compared column is an integer column.

Narrowing is strict decimal: an optional sign followed by ASCII digits that fits `i64`. Overflow, unparseable, or decorated text (`'99999999999999999999'`, `'eighteen'`, `' 18'`) cannot narrow; it keeps its textual identity, matches nothing on an integer column, and occupies its own entry. Text columns never narrow — a text comparison keeps its collation semantics and its own key, so `'18'` on a text column and `18` on an integer column never share a result. Evaluation follows the same rule: an integer column value compared with narrowable text compares numerically, while unsafe text simply matches nothing. A failed explicit cast is a binding error, not a cache entry.

Fingerprints carry a version (currently 3). Because equivalent spellings share one entry, a change stream invalidates the whole equivalence class once — one entry, one invalidation generation — rather than once per spelling.

## Run

```text
cargo test --all-targets
cargo run -- demo
cargo run -- workload 2000
```

`demo` prints a miss, an equivalent hit, an unread-column update that preserves the entry, and a range-entry change that invalidates it. `workload` compares cached results with an independent no-cache execution path and reports examined invalidation candidates.

## Persistent formats

`cache::persist` writes the current v3 text format atomically and reads native v1 and v2 records (v1 via `cache::persist::write_v1_sample`). The v3 format records each entry's fingerprint version explicitly; older formats imply theirs. V1 has no interval/frontier evidence, and every imported record — whatever its format — is retained for inspection but is conservatively ineligible for semantic reuse until refreshed. An old fingerprint record can therefore never become a false hit against current key semantics after a restart.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply, cache manifest publication, and checkpoint replacement. They are off by default and return an explicit error before or after the documented durable boundary. Author-only schedules and expected failures live outside this source tree.
