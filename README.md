# CacheDialect

CacheDialect is a small embedded relational engine used to demonstrate query-result caching with semantic invalidation. It does not apply HTTP cache rules. A cached result carries a stable query fingerprint, its bound values, projected and predicate columns, observed row identities, predicate intervals, a top-k frontier when applicable, the transaction snapshot, and the change-feed watermark that made the result reusable.

The public `CacheDialect` service supports table creation, transactional changes, parameterized `SELECT` queries, fixed read views, cache persistence, feed gap detection, audit snapshots, and full-execution fallback. Changes are classified using both old and new row images so that a row entering a range invalidates a result even when it was absent from the original output. Updates to unread columns do not invalidate ordinary projections. A missed feed sequence marks the cache unsafe; queries then execute against the database until a caller explicitly reconciles the feed at a database generation.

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

Feed checkpoints (`changefeed::checkpoint`) keep reading both `cachedialect-feed-v1` and `cachedialect-feed-v2` files.

## Receipt contract

Result publication (`CacheDialect::query` / `query_at`), transaction invalidation (`CacheDialect::transact`), and feed reconciliation (`CacheDialect::reconcile_feed` / `reconcile_feed_tracked`) all record the same `receipt::Receipt` contract in one append-only journal (`receipt::ReceiptLog`, file header `cachedialect-receipt-v1`). A service keeps an in-memory journal by default (`CacheDialect::new`); `CacheDialect::with_receipt_log(path)` / `with_receipt_dir(dir)` open a durable journal that is replayed on restart.

Every receipt carries the coordinate frontier before the operation (`predecessor_generation` / `predecessor_watermark`, the 前置代) and the frontier reached at commit (`final_generation` / `final_watermark`, the 最终水位), plus a kind-specific effect payload (published entry id/key hash; transaction id and invalidated entry ids; reconciled/retired entry ids).

The lifecycle has exactly three states:

1. `ReceiptState::NotStarted` — the plan and predecessor coordinates are durably appended before the effect;
2. `ReceiptState::Committed` — the effect is committed and its record is fsynced, but the client handoff has not been acknowledged;
3. `ReceiptState::Returned` — `ReceiptLog::mark_returned` (alias `ack` / `acknowledge`) records that the result was returned to the caller.

Recovery replays the latest record per receipt id and never advances `Committed` to `Returned` by itself. If the process exits after commit and before return, reopening the journal (or `CacheDialect::reopen_receipt_log`) still confirms the effect through the `Committed` receipt and its payload, while `ReceiptAudit::unreturned` lists exactly the receipts the client never acknowledged.

Ordering is enforced by the contract: a `Publish` receipt whose predecessor frontier is behind a frontier already committed by a newer `Invalidation`/`Reconcile` is rejected with `ReceiptError::StalePublish` (`ReceiptLog::commit_publish`); the cache store's own generation check additionally refuses a stale snapshot before any entry is installed, so an expired publication cannot overwrite a newer invalidation.

Reclamation is horizon-gated: `ReceiptLog::reclaim_before_view(ReadView)` (and `CacheDialect::reclaim_before_view`) only removes `Returned` receipts whose final coordinates are strictly older than the oldest relevant read view; `NotStarted` and `Committed` receipts are never reclaimed. A durable pass atomically compacts the journal (tmp file + rename). The service call also retires cache entries below the same generation horizon via `CacheStore::clear_retired_before`.

`oracle::audit_cache` now includes a `receipts: ReceiptAudit` snapshot with per-state/per-kind counts and the unreturned receipt ids.

## Failure controls

The production API exposes deterministic fault points at transaction batch apply (`changefeed::ConsumerFault`), cache manifest publication and invalidation (`cache::FaultPoint`), checkpoint replacement (`changefeed::ConsumerFault::BeforeCheckpoint`), and the receipt commit/return window (`receipt::ReceiptFault::AfterCommit`). They are off by default and return an explicit error before or after the documented durable boundary. `ReceiptFault::AfterCommit` fsyncs the `Committed` receipt and then fails before the `Returned` marker, which is the schedule used to verify reopen audit semantics. Author-only schedules and expected failures live outside this source tree.
