"""Resilience: repeated worker crash churn and poison jobs."""

from __future__ import annotations

import signal

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import start_worker_subprocess, stop_worker, wait_for


@pytest.mark.asyncio
async def test_repeated_sigkill_churn_no_lost_jobs() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    ids = []
    for _i in range(8):
        doc = await jobs_service.create_job(
            tenant,
            JobCreate(
                type="sleep",
                payload={"seconds": 5},
                max_attempts=5,
                timeout_seconds=30,
            ),
        )
        ids.append(str(doc["_id"]))

    proc = await start_worker_subprocess(
        "churn-1",
        extra_env={"LEASE_SECONDS": "0.35", "HEARTBEAT_SECONDS": "0.12"},
    )
    try:

        async def any_running() -> bool:
            for jid in ids:
                j = await db.jobs.find_one({"_id": jid})
                if j and j["status"] == "running":
                    return True
            return False

        await wait_for(any_running, timeout=10.0)
    finally:
        await stop_worker(proc, sig=signal.SIGKILL)

    async def drained() -> bool:
        for _ in range(20):
            job = await claiming_service.claim_next_job("rescuer")
            if job is None:
                break
            await claiming_service.complete_success(
                str(job["_id"]), int(job["fencing_token"]), "rescuer", {"ok": True}
            )
        statuses = []
        for jid in ids:
            j = await db.jobs.find_one({"_id": jid})
            statuses.append(j["status"] if j else None)
        return all(s == "succeeded" for s in statuses)

    await wait_for(drained, timeout=20.0)


@pytest.mark.asyncio
async def test_poison_job_reaches_dead_without_looping() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="fail", payload={"message": "poison"}, max_attempts=3),
    )
    job_id = str(doc["_id"])
    for i in range(3):

        async def ready(jid: str = job_id) -> bool:
            j = await db.jobs.find_one({"_id": jid})
            if not j:
                return False
            if j["status"] == "dead":
                return True
            if j["status"] != "pending" or not j.get("is_claimable"):
                return False
            return ensure_aware(j["claimable_at"]) <= await get_db_now(db)

        await wait_for(ready, timeout=5.0)
        job = await claiming_service.claim_next_job(f"poison-{i}")
        assert job is not None
        assert str(job["_id"]) == job_id
        await claiming_service.complete_failure(
            job_id, int(job["fencing_token"]), f"poison-{i}", "poison"
        )
    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "dead"
    assert stored["attempt_count"] == 3
    assert await claiming_service.claim_next_job("after-dead") is None
