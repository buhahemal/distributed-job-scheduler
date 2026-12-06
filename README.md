# Distributed Job Scheduler

Multi-tenant background job scheduler built with **Python 3.12**, **FastAPI**, and **MongoDB** (single-node replica set). Workers claim jobs with atomic leases and fencing tokens; fairness uses Start-Time Fair Queueing shared in MongoDB.

## Quick start

```bash
cp .env.example .env
docker compose up --build
```

Wait until `api` is healthy, then:

```bash
curl -s http://localhost:8000/health
```

## Demo tenant API keys

| Tenant ID      | Weight | API Key (`X-API-Key`)      |
|----------------|--------|----------------------------|
| tenant-alpha   | 1      | `demo-alpha-key-11111111`  |
| tenant-beta    | 1      | `demo-beta-key-22222222`   |
| tenant-gamma   | 3      | `demo-gamma-key-33333333`  |

Keys are stored hashed (SHA-256). Seed is idempotent.

Example:

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: demo-alpha-key-11111111' \
  -d '{"type":"echo","payload":{"hello":"world"}}'
```

## Tests

```bash
make test
# or
docker compose --profile test run --rm tests
```

Stress / soak benchmarks are marked `@pytest.mark.stress` and excluded from the default suite (`make test` / Docker test profile).

- **Local default:** does not run stress tests.
- **1k / 10k / 50k:** intended for CI (GitHub Actions) via `make test-stress` / `pytest -m stress`. The 10k and 50k runs are slow on a laptop; we do not run them locally before commit.

```bash
make test-stress
# or:
pytest -m stress -v -s
```

## Postman collection

Importable Collection v2.1 + local environment:

1. Open Postman → **Import**
2. Import [`postman/Distributed-Job-Scheduler.postman_collection.json`](postman/Distributed-Job-Scheduler.postman_collection.json)
3. Import [`postman/Local.postman_environment.json`](postman/Local.postman_environment.json)
4. Select environment **Datastride Local**
5. Run folders in order (`0. Ops` → `1. Jobs` → …). Scripts save `job_id`, `schedule_id`, `fail_job_id`, etc.

Covers: health/stats/metrics/audit, jobs CRUD + cancel + idempotency, workflows (success/cycle/cascade), schedules, DLQ replay, multi-tenant fairness keys, and expected 401/404/422/409 cases.

## Kill a worker (crash recovery)

```bash
docker compose kill -s SIGKILL worker-1
```

## Assumptions

- Missed cron ticks create **at most one catch-up job** per schedule (not one per missed tick).
- Job handlers may run more than once (**at-least-once**), but at most one run can persist a result (fencing tokens).
- Handlers must be idempotent or tolerate duplicate execution side effects.
- Lease / heartbeat / backoff values come from environment variables (shortened in tests).
- Optional extras enabled: structured JSON logs, `/metrics`, `/audit`, job `cost` for SFQ, optional per-tenant 429 limits.

## Requirement → test map

| Requirement | Test file |
|-------------|-----------|
| Tenant isolation / API | `tests/test_tenant_isolation_and_api.py`, `tests/integration/test_tenant_isolation.py` |
| Idempotency | `tests/test_idempotency.py`, `tests/unit/test_idempotency.py` |
| Claiming / leases | `tests/test_claiming_and_leases.py`, `tests/integration/test_mongodb_claiming.py`, `tests/integration/test_lease_expiration.py` |
| Crash / fencing | `tests/test_crash_and_fencing.py`, `tests/integration/test_fencing_tokens.py`, `tests/integration/test_worker_lifecycle.py`, `tests/resilience/test_worker_crash.py`, `tests/resilience/test_zombie_workers.py` |
| Clock skew | `tests/test_clock_skew.py`, `tests/resilience/test_clock_skew.py` |
| Fairness / priority | `tests/test_fairness_and_priority.py`, `tests/concurrency/test_fairness_under_load.py`, `tests/unit/test_fair_scheduler.py` |
| Retries / DLQ | `tests/test_retries_and_dlq.py`, `tests/unit/test_retry_policy.py`, `tests/concurrency/test_concurrent_replay.py` |
| DAG / workflows | `tests/test_dag_and_workflows.py`, `tests/unit/test_dag.py`, `tests/concurrency/test_concurrent_dag_updates.py` |
| Cancel / cron | `tests/test_cancel_and_cron.py`, `tests/integration/test_cancellation.py`, `tests/integration/test_cron.py` |
| Concurrent claiming | `tests/concurrency/test_concurrent_claims.py`, `tests/concurrency/test_duplicate_claims.py` |
| DB fault injection | `tests/resilience/test_database_failure.py` |
| Performance / stress | `tests/performance/` (`@pytest.mark.stress` for 1k/10k/50k) |
| Bonus features | `tests/test_bonus_features.py` |
| Regressions & edge cases | `tests/test_regressions_and_edge_cases.py` |
| Job state / validation | `tests/unit/test_job_state_machine.py` |

## Quality gates & CI

```bash
make lint       # Ruff static checks
make typecheck  # Mypy strict type checks
make security   # Bandit SAST scan
make test       # Full pytest suite in Docker against MongoDB rs0
```

CI configuration lives in `.github/workflows/ci.yml` and SonarQube configuration in `sonar-project.properties` (configure `SONAR_HOST_URL` and `SONAR_TOKEN` in CI to enable remote SonarQube reporting).

## Docs

- [ARCHITECTURE.md](ARCHITECTURE.md)
- [DSA.md](DSA.md)
- [THREATS.md](THREATS.md)
- [DECISIONS.md](DECISIONS.md) — key choices + AI mistakes we corrected
- [cursor-chat-history.md](cursor-chat-history.md) — Cursor chat export (09:10–10:27 IST)
- [AI_HISTORY.md](AI_HISTORY.md) — short index into the chat export

## Known limitations

- Fairness over small claim samples has higher variance; 1,000-claim test is the normative check.
- Cron catch-up uses the latest missed tick only.
- `/metrics` is authenticated but globally scoped (any valid tenant key).

## Improvements

Measured on local Docker (one claimer, `tests/performance/test_queue_throughput.py`):

| Jobs | Submit | Complete | Claim p95 |
|---|---|---|---|
| 1,000 | 175 jobs/s | 36 jobs/s | 20.5 ms |
| 10,000 | 157 jobs/s | 36 jobs/s | 22.1 ms |

Known limits (projected, not benchmarked): keep workers at or below 16 until fair-scheduling compare-and-swap is reworked, and expect index memory pressure above roughly 5 million stored jobs.

Planned improvements (partial claim index, TTL retention, atomic fair scheduling, batched DAG cascade, atomic rate limit, time-ordered IDs, async worker pool) are listed with their projected impact in [SCALING.md](SCALING.md).
