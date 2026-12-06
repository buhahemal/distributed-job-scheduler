# Decision notes

Directed AI build. 

## Key technical decisions

1. **pymongo AsyncMongoClient** over sync PyMongo threads — keeps FastAPI and worker heartbeats non-blocking; supports replica-set transactions for workflows/cron.
2. **Compound index claim path** over per-worker heaps — correctness under three workers without heap reconciliation.
3. **Start-Time Fair Queueing** over deficit round-robin / weighted random — natural no-credit-banking via `max(system_vtime, vt)` and `O(log T)` ready index. Weighted random rejected (can starve in the short run).
4. **Unified** `is_claimable` **+** `claimable_at` — pending jobs and expired leases share one claim query; no reaper process.
5. **Database time only** for leases and delays — satisfies ±60s clock-skew requirement; `time.monotonic()` only for local elapsed timeouts/heartbeats.

## How work was checked

- Real MongoDB pytest suite (concurrency, fencing, fairness over 1000 claims, DAG/cascade, cron single-fire).
- `datastride-explain` / `docs/explain_claim.json` — claim query uses `IXSCAN` on `idx_jobs_claim`.
- Docker Compose: mongo rs0 + seed + api + 3 workers; echo job succeeds end-to-end.
- Postman collection for manual API walkthrough (`postman/`).

## Things the AI got wrong (caught and corrected)

These are intentional admissions for evaluation — accepting unreviewed AI output would have failed the brief.

1. **Read-then-update claim** — First draft suggested `find` then `update`. Rejected; must be one `find_one_and_update` pipeline or two workers both “win.”
2. `db or get_db()` — `AsyncDatabase` forbids truthiness; switched to `db if db is not None else get_db()`.
3. `async for` **on** `aggregate()` **without await** — Async PyMongo returns a coroutine; must `await` then iterate.
4. **Naive vs aware datetime compares** — MongoDB often returns naive UTC; all comparisons go through `ensure_aware`.
5. **BSON** `null < Date` **for “no delayed jobs”** — Use far-future sentinel `9999-12-31` for `next_delayed_at` instead of null.
6. **Cancel of running job** — Fast completion must be blocked by requiring `cancel_requested=False` on fenced writes, then finalize to `canceled`.
7. **Validation 422 details** — Raw `exc.errors()` included non-JSON-serializable `ValueError` in `ctx`; sanitized via `_json_safe`.
8. **Lost claim response** — AI under-documented this; human forced the lease-expiry reclaim story into ARCHITECTURE (at-least-once + fencing).

## Counter-questions that changed the design

| Question | Impact |
|----------|--------|
| Two workers claim at the same instant? | Forced single-op claim; no TOCTOU |
| Commit succeeds, reply lost? | Document orphan lease → expiry → reclaim |
| Idle tenant returns with “saved” credit? | SFQ `max(system_vtime, vt)` |
| Two parents finish together? | Atomic pull + single unblock CAS |
| Cancel vs success race on running job? | `cancel_requested` on every fenced write |
