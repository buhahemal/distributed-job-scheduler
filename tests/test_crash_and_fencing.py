"""Crash recovery and fencing token rejection of zombie workers."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_zombie_worker_writes_rejected_after_reclaim() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"v": 1}, max_attempts=5))

    job_a = await claiming_service.claim_next_job("worker-a")
    assert job_a is not None
    token1 = int(job_a["fencing_token"])
    job_id = str(job_a["_id"])
    expires = job_a["lease_expires_at"]

    await wait_for(lambda: _expired(expires), timeout=3.0)

    job_b = await claiming_service.claim_next_job("worker-b")
    assert job_b is not None
    assert int(job_b["fencing_token"]) == token1 + 1
    token2 = int(job_b["fencing_token"])

    await claiming_service.complete_success(job_id, token2, "worker-b", {"winner": "b"})

    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.heartbeat(job_id, token1, "worker-a")
    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.complete_success(job_id, token1, "worker-a", {"winner": "a"})
    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.complete_failure(job_id, token1, "worker-a", "nope")

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "succeeded"
    assert stored["result"] == {"winner": "b"}
    assert stored["fencing_token"] == token2


async def _expired(expires) -> bool:
    now = await get_db_now()
    return now >= ensure_aware(expires) + timedelta(milliseconds=50)


@pytest.mark.asyncio
async def test_killed_worker_job_finishes_elsewhere() -> None:
    """Start a real worker subprocess, kill it mid-sleep, another worker finishes."""
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 30}, max_attempts=5, timeout_seconds=60),
    )
    job_id = str(doc["_id"])

    env = os.environ.copy()
    env["WORKER_ID"] = "crash-worker"
    env["LEASE_SECONDS"] = "0.4"
    env["HEARTBEAT_SECONDS"] = "0.15"
    env["MONGO_URI"] = os.environ["MONGO_URI"]
    env["MONGO_DB"] = os.environ["MONGO_DB"]

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.worker.runner",
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )

    async def claimed() -> bool:
        j = await db.jobs.find_one({"_id": job_id})
        return bool(j and j["status"] == "running" and j.get("lease_owner") == "crash-worker")

    await wait_for(claimed, timeout=10.0)
    mid = await db.jobs.find_one({"_id": job_id})
    assert mid is not None
    assert mid["attempt_count"] == 1

    proc.send_signal(signal.SIGKILL)
    await proc.wait()

    # Second worker reclaims after lease expiry
    async def finished() -> bool:
        # Help reclaim via library worker
        job = await claiming_service.claim_next_job("rescuer")
        if job and str(job["_id"]) == job_id:
            await claiming_service.complete_success(
                job_id, int(job["fencing_token"]), "rescuer", {"rescued": True}
            )
            return True
        j = await db.jobs.find_one({"_id": job_id})
        return bool(j and j["status"] == "succeeded")

    await wait_for(finished, timeout=10.0)
    final = await db.jobs.find_one({"_id": job_id})
    assert final is not None
    assert final["status"] == "succeeded"
    assert final["attempt_count"] == 2
    assert final["result"] == {"rescued": True}
