# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

An inner equi-join is supported: `SELECT ... FROM users JOIN plans ON users.plan_id = plans.id WHERE ...`. The two `ON` operands must be columns, one from each table; column references may be qualified (`users.name`) or bare when the name is unambiguous across the two joined tables. Ambiguous or unknown references are rejected instead of guessed. For a join, the *left* table is the one named right after `FROM`; the *right* table follows `JOIN`. Reversing the two `ON` operands yields the same fingerprint.

## Join invalidation

A cached join records, for each side, the columns it reads and the join keys it can see:

- A change to the left table is decided by evaluating the left-hand portion of the predicate on the row's old and new images, and retires the entry when either image could take part in the join (both an eligible predicate and a non-null join key). Insertion, deletion, and join-key edits are all covered by this same test.
- A change to the right table is decided by join-key membership: it retires the entry only when the old or new join key is claimed by some left row that could satisfy the predicate. An edit to a plan reachable only from outside the query's region therefore leaves the entry intact.
- Edits to columns neither side reads (not projected, filtered, ordered, or joined on) preserve the entry on either table.

Because a transaction is consumed only after the database commits a full batch, multi-table transactions swap the cache to the new generation atomically; a read view opened before the transaction keeps seeing the prior generation's entries.

## Run

```text
cargo test --all-targets
cargo run -- demo
cargo run -- join
cargo run -- workload 2000
cargo run -- joinworkload 2000
```

`demo` prints a miss, an equivalent hit, an unread-column update that preserves the entry, and a range-entry change that invalidates it. `join` prints the same shape for an equi-join, including a plan edit reachable only from another region that preserves the entry. The workloads compare cached results with an independent no-cache execution path and report examined invalidation candidates.

## Persistent formats

`cache::persist` writes the current v2 text format atomically and reads native v1 records produced by `cache::persist::write_v1_sample`. V1 has no interval/frontier evidence, so imported records are retained for inspection but are conservatively ineligible for semantic reuse until refreshed. This prevents an old record from becoming a false hit after restart.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply, cache manifest publication, and checkpoint replacement. They are off by default and return an explicit error before or after the documented durable boundary. Author-only schedules and expected failures live outside this source tree.
