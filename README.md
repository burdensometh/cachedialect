# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

## Query subset

The parser accepts `SELECT` projections from one table with `WHERE` expressions joined by `AND` or `OR`, comparisons (`=`, `!=`, `<`, `<=`, `>`, `>=`), `BETWEEN`, `IN`, `IS NULL`, `ORDER BY`, and `LIMIT`. Values can be literals or positional placeholders such as `$1`. Keywords and unquoted identifiers are case-insensitive. Equivalent conjunction order and placeholder layout produce a stable semantic fingerprint; bound values remain part of the cache key.

## Query subscriptions

`CacheDialect::subscribe(sql, params)` registers a parameterized query and returns a `Subscription` snapshot carrying the initial result executed at the current contiguous, confirmed feed watermark (`Subscription::watermark`). Every later complete `transact` batch is fanned out to all subscriptions; each subscription re-executes its query against the database at the transaction generation and compares canonical output, so a `Notification` is produced exactly when a complete transaction changes the result content. Transactions that touch only unread columns, redelivered/duplicate batches (matched by sequence and transaction id), and transactions whose projected rows are identical produce no notification.

Each subscription owns an independent cursor and a monotonic, stable notification id (`Notification::id`). `poll`/`next_notification` redelivers the oldest unacknowledged notification with the same identity until `ack`; `drain_notifications` claims the queue in bulk. A sequence jump moves the subscription to `SubscriptionStatus::Paused` and returns `SubscriptionError::Gap`; after the feed is filled, `resume_subscription` continues at the original watermark (`resume_subscription_at` can set an explicit one), while `reset_subscription` explicitly re-baselines at the current state without changing the subscription identity. Optional names are exclusive: `subscribe_named` rejects a name already owned by another subscription instead of preempting its position.

`save_subscriptions` / `load_subscriptions` write and restore subscription ids, names, cursors, baselines and queued/inflight notifications atomically (`cachedialect-subscriptions-v1`); reopening and acknowledgement loss therefore redeliver the same notification identities. The `subscription` module (also re-exported at the crate root and available through the `subscriber`, `subscriptions`, `notify`, `watch`, `events`, `stream` and `feed` alias modules) exposes `SubscriptionRegistry` for direct batch driving via `apply_batch` / `observe_all`.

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
