"""Integration: subprocess worker lifecycle, crash points, SIGTERM drain."""

from __future__ import annotations

import asyncio
import signal

import pytest

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from app.worker.runner import Worker
from tests.helpers import start_worker_subprocess, stop_worker, wait_for


@pytest.mark.asyncio
async def test_subprocess_worker_completes_echo_jobs() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    ids = []
    for i in range(3):
        doc = await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"i": i}))
        ids.append(str(doc["_id"]))

    proc = await start_worker_subprocess("lifecycle-w1")
    try:

        async def all_done() -> bool:
            for jid in ids:
                j = await db.jobs.find_one({"_id": jid})
                if not j or j["status"] != "succeeded":
                    return False
            return True

        await wait_for(all_done, timeout=15.0)
    finally:
        await stop_worker(proc, sig=signal.SIGTERM)


@pytest.mark.asyncio
async def test_sigkill_mid_job_reclaimed_elsewhere() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 30}, max_attempts=5, timeout_seconds=60),
    )
    job_id = str(doc["_id"])
    proc = await start_worker_subprocess(
        "kill-me",
        extra_env={"LEASE_SECONDS": "0.4", "HEARTBEAT_SECONDS": "0.15"},
    )
    try:

        async def claimed() -> bool:
            j = await db.jobs.find_one({"_id": job_id})
            return bool(j and j["status"] == "running" and j.get("lease_owner") == "kill-me")

        await wait_for(claimed, timeout=10.0)
        await stop_worker(proc, sig=signal.SIGKILL)

        async def rescued() -> bool:
            job = await claiming_service.claim_next_job("rescuer")
            if job and str(job["_id"]) == job_id:
                await claiming_service.complete_success(
                    job_id, int(job["fencing_token"]), "rescuer", {"ok": True}
                )
                return True
            j = await db.jobs.find_one({"_id": job_id})
            return bool(j and j["status"] == "succeeded")

        await wait_for(rescued, timeout=10.0)
        final = await db.jobs.find_one({"_id": job_id})
        assert final is not None
        assert final["status"] == "succeeded"
        assert final["attempt_count"] == 2
    finally:
        if proc.returncode is None:
            await stop_worker(proc, sig=signal.SIGKILL)


@pytest.mark.asyncio
async def test_sigterm_drains_current_job_without_claiming_next() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    first = await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 0.6}, max_attempts=2, timeout_seconds=10),
    )
    second = await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"next": True}))

    worker = Worker()
    task = asyncio.create_task(worker.run())

    async def running() -> bool:
        j = await db.jobs.find_one({"_id": first["_id"]})
        return bool(j and j["status"] == "running")

    await wait_for(running, timeout=5.0)
    worker.request_stop()
    await asyncio.wait_for(task, timeout=5.0)

    done = await db.jobs.find_one({"_id": first["_id"]})
    pending = await db.jobs.find_one({"_id": second["_id"]})
    assert done is not None and done["status"] == "succeeded"
    assert pending is not None and pending["status"] == "pending"


@pytest.mark.asyncio
async def test_crash_before_claim_leaves_job_pending() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(tenant, JobCreate(type="echo", payload={}))
    # Simulate worker dying before claim — job must remain claimable.
    stored = await db.jobs.find_one({"_id": doc["_id"]})
    assert stored is not None
    assert stored["status"] == "pending"
    assert stored["is_claimable"] is True
    claimed = await claiming_service.claim_next_job("later")
    assert claimed is not None
    assert str(claimed["_id"]) == str(doc["_id"])
