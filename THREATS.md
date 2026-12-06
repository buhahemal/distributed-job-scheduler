# Failure and threat note

1. **Queue flood / huge payloads** — Payload capped at 64 KB (422). Optional per-tenant `rate_limit_per_sec` / `max_concurrent_jobs` return 429. Fair SFQ prevents one tenant from starving others; we did not add global cluster-wide admission control.

2. **Cross-tenant ID guessing** — Every read/cancel/replay scopes by `tenant_id`; misses return 404 (same as unknown id).

3. **Huge / cyclic workflows** — Hard limit 500 jobs; 3-color DFS rejects loops with path in 422; unknown keys rejected.

4. **Poison jobs** — `max_attempts` + DLQ stop infinite loops; `timeout_seconds` stops hung handlers that keep heartbeating; `PermanentError` skips retries.

5. **Client retry duplicates** — `Idempotency-Key` unique per tenant; concurrent duplicates return the same job.

6. **Slow / frozen / disconnected worker** — Lease expiry + fencing tokens; zombies cannot overwrite results.

7. **Wrong clocks** — Lease/`run_at`/cron use MongoDB `$$NOW` / `hello.localTime`, not worker wall clocks.

8. **Stolen API key** — Keys stored hashed; no rotation/UI in scope. Compromise equals full tenant access until the key is rotated out-of-band.

9. **Aggressive cron** — Unique `(schedule_id, scheduled_tick_at)` plus CAS on `next_run_at`; missed downtime creates at most one catch-up job (documented), not a storm of backfill jobs.
