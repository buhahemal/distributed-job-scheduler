# Scaling: measured results, projected limits, and planned improvements

This file separates three kinds of numbers:

- **Measured**: produced by a test run on this codebase. The run is named.
- **Projected**: calculated from the code path and round-trip counts. Not benchmarked.
- **Target**: what the planned improvements should reach. Not yet built or measured.

## 1. Measured

Environment: local Docker (`mongo:7` single-node replica set), one Python process, one claimer loop. Source: `tests/performance/test_queue_throughput.py`, stress-marked run (`pytest -m stress`).

| Test | Jobs | Submit (`POST /jobs` path) | Complete (claim + success) | Claim p50 | Claim p95 | Claim p99 |
|---|---|---|---|---|---|---|
| `test_queue_throughput_1000` | 1,000 | 175.2 jobs/s | 36.2 jobs/s | 16.0 ms | 20.5 ms | 22.9 ms |
| `test_queue_throughput_10000` | 10,000 | 156.8 jobs/s | 35.7 jobs/s | 16.7 ms | 22.1 ms | 29.3 ms |

Other measured results:

- Standard suite (`ruff`, `mypy`, `bandit`, `pytest -m "not stress"`): 120 passed, 3 deselected, in 234 s.
- Stress run for `test_queue_throughput_50000`: **not measured**. The run was aborted after about 1,105 s.

What the measured numbers mean:

- Claim latency stays flat between 1,000 and 10,000 jobs (p50 about 16 ms). Queue depth alone did not slow the claim path in this range.
- Completion throughput is about 36 jobs/s for one claimer. Each job costs about 28 ms end to end, which matches several sequential round-trips per job.
- Only one claimer was measured. Multi-worker and multi-API numbers are not measured yet.

## 2. Projected (not benchmarked)

These come from reading the code and counting round-trips and index sizes.

### 2.1 Round-trips per job

- Worker side: about 26 sequential MongoDB round-trips per job lifecycle. About 9 of them are `hello` calls from `get_db_now`.
- API side: about 6 sequential round-trips per `POST /jobs`.

### 2.2 Worker throughput

- Concurrency is 1 job per worker process (`app/worker/runner.py`).
- Local Docker with 3 workers: about 90–105 jobs/s (projected from the 36 jobs/s single-claimer measurement).
- Cross-AZ cloud, one worker: about 19–25 jobs/s (projected from a 1.5–2.0 ms round-trip).

### 2.3 Fair-scheduling contention (`app/services/fairness.py`)

- `select_tenant_for_claim` retries compare-and-swap up to 16 times.
- Above about 16 concurrent claiming workers, some workers can exhaust retries and see an empty queue while jobs remain.
- Each claim also writes the single `scheduler_state {_id: "global"}` document. This is a shared hot spot.

### 2.4 Index memory (`app/db.py`)

`jobs` has 11 indexes. `idx_jobs_claim` is not partial, so terminal jobs stay in the index. Random `uuid4()` string IDs fragment B-tree pages.

| Stored jobs | Projected index RAM (jobs + audit) | Expected behavior |
|---|---|---|
| 1 million | about 2.4 GB | fits in an 8 GB node |
| 5–8 million | about 12–19 GB | near WiredTiger cache limit on a 32 GB node |
| 10 million | about 24–28 GB | index pages evict to disk; write throughput could drop several-fold |
| 100 million | about 240–280 GB | not viable without partial index, TTL, and time-ordered IDs |

### 2.5 Endpoint cost

- `GET /stats`: one `$group` over all of a tenant's jobs. Projected about 10 ms at 10k jobs and several seconds at 5 million.
- `GET /metrics`: `$group` over all pending and blocked jobs plus three `audit_events` counts. Projected about 200 ms at 100k queued and 2–5 s at 1–2 million queued.
- Rate limit (`check_rate_and_concurrency`): `count_documents` is not atomic. Parallel requests can all pass the check in the same window.
- `POST /workflows` with 500 jobs at 64 KB each: payload validation runs on the event loop. Projected 150–300 ms blocking per request.
- DAG cascade: one sequential round-trip group per node. Projected about 2,000 round-trips for a 500-node DAG.

### 2.6 Known numeric risks

- `virtual_time` is a float. Long-running precision drift is possible after very many claims. Not observed in tests.
- A single job can declare unlimited `depends_on` entries (no `max_length`). Fan-in cost grows quadratically.

## 3. Planned improvements

Each item lists the bottleneck it removes. None is implemented yet.

| # | Improvement | Bottleneck removed |
|---|---|---|
| 1 | Partial index on `is_claimable: True` for the claim path | Index RAM grows with all jobs, not active jobs |
| 2 | TTL index on terminal `jobs.finished_at` and `audit_events.created_at` | Unbounded storage growth |
| 3 | Single-operation tenant selection with integer virtual time | CAS retries and float drift |
| 4 | Lazy ready-flag updates | Extra round-trips on every completion |
| 5 | Batched DAG cascade (level by level) | Round-trips grow with node count |
| 6 | Atomic token-bucket rate limit | Race and full scans under floods |
| 7 | Time-ordered IDs (UUIDv7) | B-tree page fragmentation |
| 8 | Async worker pool with batched heartbeats | One job per worker process |
| 9 | Cached server clock offset | One `hello` round-trip per clock read |
| 10 | Materialized status counters and metrics rollups | Full scans for stats and metrics |

### Target (not measured)

With items 1–9 in place, the design target is about 2–4 round-trips per job and about 3,000–10,000 jobs/s on one replica set. This is a goal to measure against, not a result.

## 4. How to reproduce the measured numbers

```bash
docker compose up -d mongo
docker compose --profile test run --rm tests   # runs the standard suite
.venv/bin/pytest -m stress tests/performance/test_queue_throughput.py -s
```

Rerun the stress tests after each improvement and record results in section 1.
