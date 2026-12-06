# Architecture

## 1. System parts and flow

```mermaid
flowchart LR
    Client[Client] -->|X-API-Key REST| API[FastAPI]
    API --> Mongo[(MongoDB rs0)]
    W1[worker-1] --> Mongo
    W2[worker-2] --> Mongo
    W3[worker-3] --> Mongo
```

1. Client `POST /jobs` with `X-API-Key`. API validates, inserts a job (`pending` or `blocked`), updates tenant ready flags, returns the job.
2. A worker selects a tenant via SFQ (`tenants.virtual_time`), then atomically claims one job with `find_one_and_update` (lease + fencing token + attempt++).
3. Worker runs the handler while heartbeating. On success/failure it writes with `{job_id, fencing_token}`; mismatched tokens are rejected.
4. Client `GET /jobs/{id}` reads the stored result.

Cron ticks run inside each worker loop: claim a due schedule document, insert at most one job for the catch-up tick under a unique `(schedule_id, scheduled_tick_at)` index.

## 2. Data model

| Collection | Purpose |
|---|---|
| `tenants` | API key hash, weight, SFQ `virtual_time`, `has_ready_now`, `next_delayed_at` |
| `scheduler_state` | Singleton `{_id:"global", system_vtime}` |
| `jobs` | Job lifecycle, lease, fencing token, DAG fields, DLQ errors |
| `schedules` | Cron templates and `next_run_at` |
| `audit_events` | Bonus audit trail |

**Key indexes**

- `idx_jobs_claim`: `(tenant_id, is_claimable, priority:-1, claimable_at, created_at)` — next job
- `idx_jobs_tenant_depends_on`: `(tenant_id, depends_on)` — children without collection scan
- `idx_jobs_idempotency` / `idx_jobs_schedule_tick` — uniqueness
- `idx_tenants_sfq_ready`: `(has_ready_now, virtual_time)` — fair tenant pick

Fairness state lives in MongoDB so three workers share one consistent view.

## 3. The claim

Claim is one `find_one_and_update` with an aggregation pipeline that:

- matches `is_claimable` and `claimable_at <= $$NOW`
- sets `status=running`, increments `attempt_count` and `fencing_token`
- sets `lease_owner` / `lease_expires_at` from `$$NOW`
- leaves the job reclaimable when attempts remain by setting `claimable_at = lease_expires_at`

Two workers cannot both succeed: MongoDB applies the update to at most one matching document. If the reply is lost on the network, the worker that did not observe success simply does not hold a token; the lease expires and another worker reclaims (at-least-once execution, fencing protects the result).

## 4. Leases and fencing

Timeline: claim → heartbeat (~lease/3) → complete or expire → reclaim.

Zombie case: Worker A gets token 1, freezes past lease. Worker B claims token 2 and finishes. A wakes and writes with token 1; the filter `{fencing_token:1, status:running}` matches nothing. B’s result remains.

Writes that carry the token: heartbeat, success, failure, cancel finalization checks.

## 5. Time

Every lease/`run_at`/cron decision uses MongoDB server time (`hello.localTime` and `$$NOW` in pipelines). Workers use `time.monotonic()` only for local heartbeat cadence and `timeout_seconds`. A wrong worker wall clock cannot make a delayed job start early or extend a lease.

## 6. Fairness (Start-Time Fair Queueing)

Ready tenants are ordered by `virtual_time`. On selection:

`start_tag = max(system_vtime, tenant.virtual_time)`  
`tenant.virtual_time = start_tag + cost/weight`  
`system_vtime = max(system_vtime, start_tag)`

Weights 1, 1, 3 → about 20%, 20%, 60% of claims. Idle tenants catch up to `system_vtime` (no banked credit). Only one tenant ready → it may use all workers.

Trade-off: DB round-trips and CAS retries under contention, in exchange for correct shared fairness.

## 7. Retries and DLQ

Failures (handler error, timeout, lease expiry with attempts left) reschedule with  
`min(cap, base * 2^(N-1)) * U(0.5, 1.0)`.  
`PermanentError` or exhausted attempts → `dead` with last 10 errors.  
Replay resets `attempt_count` to 0, keeps history, leaves fencing token to keep growing; repeat replay is a no-op.

## 8. DAG and cascade

Dependencies stored as `depends_on` + `pending_parent_ids`. Children found via multikey index. Cycles detected with 3-color DFS; path reported in 422. Parents finishing together each `$pull` once; unblock when empty is a single CAS to `pending`. Cascade is BFS with a `visited` set for diamonds; policies `cancel` / `hold` / `continue`.

## 9. Failure halfway

| Failure | Recovery |
|---|---|
| Worker dies mid-job | Lease expires; another worker reclaims; attempt counted |
| API dies after insert before reply | Job exists; client retries with Idempotency-Key |
| Workflow halfway | Replica-set transaction rolls back |
| Cron dies between tick claim and insert | Unique tick index + next_run_at CAS; at most one job |

## 10. Running on AWS

- API: ECS Fargate service behind ALB; workers: ECS service scaled on queue depth (pending count / CloudWatch).
- MongoDB Atlas (or DocumentDB with careful feature check); Secrets Manager for URI and seed keys.
- Deploys: SIGTERM drain on workers; rolling update.
- First bottleneck at 100×: claim contention on hot tenants and fairness CAS → shard by tenant or batch claims; secondary: index working set size.

## What I left out / next

- SSE live status and richer audit query filters.
- Adaptive lease length per job type.
- Separate cron scheduler process if worker load grows.
