# Data Structures and Algorithms

## 6.1 Picking the next job — compound index

**Choice:** MongoDB compound index (not an in-memory heap). Three workers must not each maintain a divergent heap; the database is the single source of order.

**Order:** fair tenant first (SFQ outside the job query), then inside a tenant: `priority DESC`, `claimable_at ASC`, `created_at ASC`.

**Index:** `idx_jobs_claim` on `(tenant_id: 1, is_claimable: 1, priority: -1, claimable_at: 1, created_at: 1)`.

**Costs (N = waiting jobs for a tenant, T = ready tenants):**

| Operation | Cost |
|---|---|
| Add a job | `O(log N)` index insert + `O(1)` tenant flag update |
| Claim next job | `O(log T)` tenant pick + `O(log N)` indexed claim |
| Reclaim expired lease | Same as claim — expired running jobs stay `is_claimable` with `claimable_at = lease_expires_at`; no separate reaper |

**explain() proof:** full output in [docs/explain_claim.json](docs/explain_claim.json). Winning plan uses `IXSCAN` on `idx_jobs_claim` (not `COLLSCAN`):

```json
{
  "stage": "FETCH",
  "inputStage": {
    "stage": "IXSCAN",
    "keyPattern": {
      "tenant_id": 1,
      "is_claimable": 1,
      "priority": -1,
      "claimable_at": 1,
      "created_at": 1
    },
    "indexName": "idx_jobs_claim"
  }
}
```

## 6.2 Topological sort / cycle detection

**Algorithm:** 3-color DFS (`WHITE/GRAY/BLACK`). A back-edge to a `GRAY` node yields cycle path `a -> b -> c -> a`.

**Time:** `O(V + E)` for V jobs and E dependency edges (workflows capped at 500 jobs).

**Cascade cancel:** iterative BFS with a `visited` set. Atomic status CAS (`blocked|pending → canceled`) ensures a diamond descendant is processed once. Finite graph + visited set prevents infinite loops.

**Finding children:** multikey index `idx_jobs_tenant_depends_on` on `(tenant_id, depends_on)` — `O(deg_out + log N)`, no full collection scan.

## 6.3 Fair queueing — Start-Time Fair Queueing (SFQ)

**State in MongoDB:** `tenants.virtual_time`, `tenants.has_ready_now`, `scheduler_state.system_vtime`.

**Pick next tenant:** lowest `virtual_time` among `has_ready_now=True` via `idx_tenants_sfq_ready` (`O(log T)`).

**Update:**
```
start_tag = max(system_vtime, tenant.virtual_time)
tenant.virtual_time = start_tag + (cost / weight)
system_vtime = max(system_vtime, start_tag)
```

**Worked example (weights 1, 1, 3; cost=1):**

| Step | Pick | start_tag | new VT (A,B,G) | system |
|---|---|---|---|---|
| 1 | G | 0 | 0, 0, 1/3 | 0 |
| 2 | A | 0 | 1, 0, 1/3 | 0 |
| 3 | B | 0 | 1, 1, 1/3 | 0 |
| 4 | G | 1/3 | 1, 1, 2/3 | 1/3 |
| 5 | G | 2/3 | 1, 1, 1 | 2/3 |
| … | … | … | … | … |

Over many claims, shares approach 20% / 20% / 60%.

**No banked credit:** idle tenant’s next `start_tag` is `max(system_vtime, vt)`, so it catches up instead of dumping saved credit.

**Concurrency:** tenant CAS on `virtual_time`; loser retries. Empty claim refunds reservation.

**Cost of one decision:** `O(log T)` with the ready index — better than scanning all T tenants. Acceptable even if it were `O(T)` for small tenant counts; the index keeps it logarithmic as T grows.
