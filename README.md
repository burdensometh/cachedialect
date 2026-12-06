# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Interactive transactions

Besides the one-shot `transact(vec![WriteOp, ...])` batch, the service supports staged interactive transactions:

```rust
let mut tx = service.begin_transaction();   // also `begin`, `begin_tx`, `start_transaction`
tx.write(WriteOp::upsert("users", row));    // repeated writes to one row fold
let inside = tx.query("select id,age from users where id = $1", &[Value::Int(1)])?;
let outcome = tx.commit(&mut service)?;     // or service.commit_transaction(tx)?
// tx.rollback() / service.rollback_transaction(tx) discards the handle
```

Guarantees:

- **Read-your-writes / isolation.** A transaction reads a private database snapshot taken at `begin` plus its folded staged overlay. Its own queries see its writes; the shared database, read views and cache only observe committed state.
- **Net-change folding.** Multiple writes to the same row collapse to one change computed from the committed image at commit boundary to the final image. An edit that is undone, a delete followed by re-insert of the same row, or a same-value net write produces no feed change and no cache invalidation.
- **Optimistic read conflict.** Every row observed by a transaction's queries is recorded. If another committed transaction rewrote (or deleted) any such row after the snapshot, `commit` returns `ServiceError::Transaction(TransactionError::Conflict { .. })` and applies nothing.
- **One feed batch per commit.** Each successful commit assigns one contiguous sequence and delivers exactly one `TransactionBatch` through the change feed, so cache invalidation is driven by the folded net changes only.
- **Cache isolation.** Queries inside a transaction execute directly against the snapshot/overlay; they never look up or publish in the shared `CacheStore`, so staged results cannot pollute it.

A closure form is also available: `service.with_transaction(|tx| { ... })` commits on `Ok` and rolls back on `Err`.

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
