"""Regression, security, validation, concurrency, and worker-lifecycle tests."""

from __future__ import annotations

import asyncio
import base64
import json
import time
from datetime import timedelta

import pytest
from httpx import AsyncClient

from app.config import get_settings
from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate, ScheduleCreate, ScheduleJobTemplate
from app.services import claiming as claiming_service
from app.services import fairness as fairness_service
from app.services import jobs as jobs_service
from app.services import schedules as schedules_service
from app.worker.runner import Worker
from tests.helpers import auth, wait_for


@pytest.mark.asyncio
async def test_cursor_nosql_injection_rejected_with_422(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    malicious = base64.urlsafe_b64encode(
        json.dumps({"c": "2026-01-01T00:00:00Z", "i": {"$gt": ""}}).encode("utf-8")
    ).decode("ascii")
    r_jobs = await client.get(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        params={"cursor": malicious},
    )
    assert r_jobs.status_code == 422

    r_audit = await client.get(
        "/audit",
        headers=auth(None, keys["tenant-alpha"]),
        params={"cursor": malicious},
    )
    assert r_audit.status_code == 422


@pytest.mark.asyncio
async def test_invalid_job_status_filter_returns_422(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    r = await client.get(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        params={"status": "not_a_valid_status"},
    )
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_empty_idempotency_key_returns_422_not_500(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    for header_val in ("", "   "):
        r = await client.post(
            "/jobs",
            headers=auth({"Idempotency-Key": header_val}, keys["tenant-alpha"]),
            json={"type": "echo", "payload": {"k": 1}},
        )
        assert r.status_code == 422


@pytest.mark.asyncio
async def test_workflow_validation_and_500_deep_chain(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    r_conflict = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={
            "jobs": [
                {
                    "key": "j1",
                    "type": "echo",
                    "payload": {},
                    "run_at": "2027-01-01T00:00:00Z",
                    "delay_seconds": 5,
                }
            ]
        },
    )
    assert r_conflict.status_code == 422

    r_overflow = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={"jobs": [{"key": "j1", "type": "echo", "payload": {}, "delay_seconds": 1e20}]},
    )
    assert r_overflow.status_code == 422

    # Deep 500-node chain must not hit Python recursion limit.
    chain = [
        {
            "key": f"n{i}",
            "type": "echo",
            "payload": {"i": i},
            "depends_on": [f"n{i - 1}"] if i > 0 else [],
        }
        for i in range(500)
    ]
    r_deep = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={"jobs": chain},
    )
    assert r_deep.status_code == 201
    assert len(r_deep.json()["jobs"]) == 500


@pytest.mark.asyncio
async def test_workflow_respects_tenant_rate_limit_429(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    await db.tenants.update_one(
        {"_id": "tenant-alpha"},
        {"$set": {"rate_limit_per_sec": 3}},
    )
    r = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={"jobs": [{"key": f"k{i}", "type": "echo", "payload": {}} for i in range(4)]},
    )
    assert r.status_code == 429


@pytest.mark.asyncio
async def test_schedule_validation_and_tenant_isolation(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    big = {"data": "x" * (65 * 1024)}
    r_big = await client.post(
        "/schedules",
        headers=auth(None, keys["tenant-alpha"]),
        json={"cron": "* * * * *", "job_template": {"type": "echo", "payload": big}},
    )
    assert r_big.status_code == 422

    r_bad_date = await client.post(
        "/schedules",
        headers=auth(None, keys["tenant-alpha"]),
        json={"cron": "0 0 31 2 *", "job_template": {"type": "echo", "payload": {}}},
    )
    assert r_bad_date.status_code == 422

    r_ok = await client.post(
        "/schedules",
        headers=auth(None, keys["tenant-alpha"]),
        json={"cron": "*/5 * * * *", "job_template": {"type": "echo", "payload": {}}},
    )
    assert r_ok.status_code == 201
    sched_id = r_ok.json()["id"]

    r_list_beta = await client.get("/schedules", headers=auth(None, keys["tenant-beta"]))
    assert r_list_beta.status_code == 200
    assert all(s["id"] != sched_id for s in r_list_beta.json())

    r_del_beta = await client.delete(
        f"/schedules/{sched_id}", headers=auth(None, keys["tenant-beta"])
    )
    assert r_del_beta.status_code == 404


@pytest.mark.asyncio
async def test_replay_never_dead_pending_job_returns_409(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    created = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    assert created.status_code == 201
    job_id = created.json()["id"]

    r = await client.post(f"/dlq/{job_id}/replay", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 409


@pytest.mark.asyncio
async def test_post_job_depending_on_already_finished_parents(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    # Already succeeded parent -> child must start pending, not permanently blocked.
    await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"p": "ok"}))
    p_ok = await claiming_service.claim_next_job("w-p")
    assert p_ok is not None
    await claiming_service.complete_success(
        str(p_ok["_id"]), int(p_ok["fencing_token"]), "w-p", {"done": True}
    )

    r_child = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}, "depends_on": [str(p_ok["_id"])]},
    )
    assert r_child.status_code == 201
    assert r_child.json()["status"] == "pending"
    assert r_child.json()["pending_parent_ids"] == []

    # Already dead parent -> follow on_parent_failure policy.
    p_dead_doc = await jobs_service.create_job(
        tenant, JobCreate(type="fail", payload={"permanent": True}, max_attempts=1)
    )
    # Claim p_dead (first drain r_child if picked)
    claimed = await claiming_service.claim_next_job("w-d")
    while claimed is not None and str(claimed["_id"]) != str(p_dead_doc["_id"]):
        await claiming_service.complete_success(
            str(claimed["_id"]), int(claimed["fencing_token"]), "w-d", {}
        )
        claimed = await claiming_service.claim_next_job("w-d")
    assert claimed is not None
    await claiming_service.complete_failure(
        str(claimed["_id"]), int(claimed["fencing_token"]), "w-d", "boom", permanent=True
    )
    dead_id = str(p_dead_doc["_id"])

    r_cancel = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "depends_on": [dead_id], "on_parent_failure": "cancel"},
    )
    assert r_cancel.status_code == 201
    assert r_cancel.json()["status"] == "canceled"
    assert r_cancel.json()["canceled_by_parent_id"] == dead_id

    r_hold = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "depends_on": [dead_id], "on_parent_failure": "hold"},
    )
    assert r_hold.status_code == 201
    assert r_hold.json()["status"] == "blocked"

    r_cont = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "depends_on": [dead_id], "on_parent_failure": "continue"},
    )
    assert r_cont.status_code == 201
    assert r_cont.json()["status"] == "pending"


@pytest.mark.asyncio
async def test_cancel_running_then_worker_crash_never_reclaims(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 20}, max_attempts=3)
    )
    job_id = str(doc["_id"])

    claimed = await claiming_service.claim_next_job("crashed-worker")
    assert claimed is not None
    expires = ensure_aware(claimed["lease_expires_at"])

    r = await client.post(f"/jobs/{job_id}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 200
    assert r.json()["cancel_requested"] is True

    async def past_expiry() -> bool:
        return await get_db_now(db) >= expires + timedelta(milliseconds=50)

    await wait_for(past_expiry, timeout=3.0)

    # Another worker must NOT reclaim the canceled job; lease expiry finalizes cancel.
    other = await claiming_service.claim_next_job("worker-2")
    assert other is None

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "canceled"
    assert stored["attempt_count"] == 1


@pytest.mark.asyncio
async def test_worker_stops_handler_quickly_on_cancel_heartbeat(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 30}, max_attempts=3, timeout_seconds=60),
    )
    job_id = str(doc["_id"])

    worker = Worker()
    claimed = await claiming_service.claim_next_job(worker.worker_id)
    assert claimed is not None

    started = time.monotonic()
    exec_task = asyncio.create_task(worker._execute_job(claimed))
    await asyncio.sleep(0.05)

    r = await client.post(f"/jobs/{job_id}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 200

    await asyncio.wait_for(exec_task, timeout=3.0)
    elapsed = time.monotonic() - started
    assert elapsed < 3.0

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "canceled"


@pytest.mark.asyncio
async def test_worker_graceful_drain_keeps_heartbeating_past_lease() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    first = await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 0.75}, max_attempts=2, timeout_seconds=10),
    )
    second = await jobs_service.create_job(
        tenant,
        JobCreate(type="echo", payload={"after": True}),
    )

    worker = Worker()
    worker_task = asyncio.create_task(worker.run())

    async def first_running() -> bool:
        j = await db.jobs.find_one({"_id": first["_id"]})
        return bool(j and j["status"] == "running")

    await wait_for(first_running, timeout=3.0)
    # Simulate SIGTERM while running a job longer than LEASE_SECONDS (0.3s).
    worker.request_stop()

    await asyncio.wait_for(worker_task, timeout=5.0)

    done_first = await db.jobs.find_one({"_id": first["_id"]})
    untouched_second = await db.jobs.find_one({"_id": second["_id"]})
    assert done_first is not None and done_first["status"] == "succeeded"
    assert untouched_second is not None and untouched_second["status"] == "pending"


@pytest.mark.asyncio
async def test_worker_timeout_records_clear_error_message() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 10}, max_attempts=2, timeout_seconds=1),
    )

    worker = Worker()
    claimed = await claiming_service.claim_next_job(worker.worker_id)
    assert claimed is not None
    await worker._execute_job(claimed)

    stored = await db.jobs.find_one({"_id": doc["_id"]})
    assert stored is not None
    assert stored["status"] == "pending"
    assert stored["attempt_count"] == 1
    assert "timeout_seconds" in (stored.get("last_error") or "")


@pytest.mark.asyncio
async def test_concurrent_refresh_and_enqueue_never_loses_wakeup() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    for round_i in range(25):
        await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
        await db.tenants.update_one(
            {"_id": "tenant-alpha"},
            {"$set": {"has_ready_now": False, "ready_seq": 0}},
        )

        async def do_enqueue(idx: int = round_i) -> None:
            await jobs_service.create_job(
                tenant, JobCreate(type="echo", payload={"round": idx}), db=db
            )

        async def do_refresh() -> None:
            await fairness_service.refresh_tenant_ready_flags(db, "tenant-alpha")

        await asyncio.gather(do_enqueue(), do_refresh(), do_refresh())
        t = await db.tenants.find_one({"_id": "tenant-alpha"})
        assert t is not None
        assert t["has_ready_now"] is True

        claimed = await claiming_service.claim_next_job("wakeup-w")
        assert claimed is not None


@pytest.mark.asyncio
async def test_max_concurrent_jobs_429(client: AsyncClient, keys: dict[str, str]) -> None:
    db = get_db()
    await db.tenants.update_one(
        {"_id": "tenant-alpha"},
        {"$set": {"max_concurrent_jobs": 1}},
    )
    r1 = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "sleep", "payload": {"seconds": 10}},
    )
    assert r1.status_code == 201
    claimed = await claiming_service.claim_next_job("limit-w")
    assert claimed is not None

    r2 = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    assert r2.status_code == 429


@pytest.mark.asyncio
async def test_metrics_counts_reclaimed_lease_expiries(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(tenant, JobCreate(type="sleep", payload={"seconds": 5}))
    j1 = await claiming_service.claim_next_job("exp-w1")
    assert j1 is not None
    expires = ensure_aware(j1["lease_expires_at"])

    async def expired() -> bool:
        return await get_db_now(db) >= expires + timedelta(milliseconds=50)

    await wait_for(expired, timeout=3.0)
    j2 = await claiming_service.claim_next_job("exp-w2")
    assert j2 is not None

    m = await client.get("/metrics", headers=auth(None, keys["tenant-alpha"]))
    assert m.status_code == 200
    assert m.json()["lease_expiries"] >= 1


@pytest.mark.asyncio
async def test_cron_schedule_worker_end_to_end() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    sched = await schedules_service.create_schedule(
        tenant,
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(type="echo", payload={"e2e": 1}),
        ),
    )
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(seconds=10)}},
    )
    created = await schedules_service.process_due_schedules("cron-w")
    assert created == 1
    assert get_settings().mongo_db


@pytest.mark.asyncio
async def test_concurrent_claimers_retry_sfq_cas_without_dropping() -> None:
    db = get_db()
    tenants = [
        await db.tenants.find_one({"_id": tid})
        for tid in ("tenant-alpha", "tenant-beta", "tenant-gamma")
    ]
    assert all(t is not None for t in tenants)
    for idx, t in enumerate(tenants):
        assert t is not None
        for j in range(4):
            await jobs_service.create_job(t, JobCreate(type="echo", payload={"t": idx, "j": j}))

    async def claim_one(wid: str) -> str | None:
        job = await claiming_service.claim_next_job(wid)
        return str(job["_id"]) if job is not None else None

    results = await asyncio.gather(*[claim_one(f"w-{i}") for i in range(12)])
    claimed_ids = [r for r in results if r is not None]
    assert len(claimed_ids) == 12
    assert len(set(claimed_ids)) == 12


@pytest.mark.asyncio
async def test_returning_idle_tenant_shares_fairly_without_credit_burst() -> None:
    db = get_db()
    alpha = await db.tenants.find_one({"_id": "tenant-alpha"})
    gamma = await db.tenants.find_one({"_id": "tenant-gamma"})
    assert alpha is not None and gamma is not None

    for i in range(60):
        await jobs_service.create_job(gamma, JobCreate(type="echo", payload={"i": i}))
    for i in range(60):
        j = await claiming_service.claim_next_job(f"g-{i}")
        assert j is not None

    # Now enqueue 20 jobs for both idle alpha (weight=1) and active gamma (weight=3).
    for i in range(20):
        await jobs_service.create_job(alpha, JobCreate(type="echo", payload={"a": i}))
        await jobs_service.create_job(gamma, JobCreate(type="echo", payload={"g": i}))

    picks: list[str] = []
    for i in range(20):
        j = await claiming_service.claim_next_job(f"mix-{i}")
        assert j is not None
        picks.append(str(j["tenant_id"]))

    alpha_count = picks.count("tenant-alpha")
    gamma_count = picks.count("tenant-gamma")
    # Ideal 1:3 over 20 claims is 5 alpha, 15 gamma; idle alpha must NOT burst all 20.
    assert 3 <= alpha_count <= 8
    assert 12 <= gamma_count <= 17
