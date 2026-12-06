"""Integration: multi-cycle zombie fencing and monotonic tokens."""

from __future__ import annotations

from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


async def _wait_expired(expires) -> None:
    async def past() -> bool:
        return await get_db_now() >= ensure_aware(expires) + timedelta(milliseconds=50)

    await wait_for(past, timeout=3.0)


@pytest.mark.asyncio
async def test_multi_cycle_zombie_writes_rejected() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(tenant, JobCreate(type="echo", payload={}, max_attempts=5))

    a = await claiming_service.claim_next_job("worker-a")
    assert a is not None
    token1 = int(a["fencing_token"])
    job_id = str(a["_id"])
    await _wait_expired(a["lease_expires_at"])

    b = await claiming_service.claim_next_job("worker-b")
    assert b is not None
    token2 = int(b["fencing_token"])
    assert token2 == token1 + 1
    await _wait_expired(b["lease_expires_at"])

    c = await claiming_service.claim_next_job("worker-c")
    assert c is not None
    token3 = int(c["fencing_token"])
    assert token3 == token2 + 1
    await claiming_service.complete_success(job_id, token3, "worker-c", {"winner": "c"})

    for token, wid in ((token1, "worker-a"), (token2, "worker-b")):
        with pytest.raises(claiming_service.LeaseLostError):
            await claiming_service.heartbeat(job_id, token, wid)
        with pytest.raises(claiming_service.LeaseLostError):
            await claiming_service.complete_success(job_id, token, wid, {"stale": True})
        with pytest.raises(claiming_service.LeaseLostError):
            await claiming_service.complete_failure(job_id, token, wid, "stale fail")
        await claiming_service.release_lease_clean(job_id, token, wid)

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "succeeded"
    assert stored["result"] == {"winner": "c"}
    assert stored["fencing_token"] == token3


@pytest.mark.asyncio
async def test_fencing_token_keeps_growing_after_retry_and_replay() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant, JobCreate(type="fail", payload={"message": "x"}, max_attempts=2)
    )
    job_id = str(doc["_id"])

    j1 = await claiming_service.claim_next_job("w1")
    assert j1 is not None
    t1 = int(j1["fencing_token"])
    await claiming_service.complete_failure(job_id, t1, "w1", "x")

    async def claimable() -> bool:
        j = await db.jobs.find_one({"_id": job_id})
        if not j or j["status"] != "pending":
            return False
        return ensure_aware(j["claimable_at"]) <= await get_db_now(db)

    await wait_for(claimable, timeout=5.0)
    j2 = await claiming_service.claim_next_job("w2")
    assert j2 is not None
    t2 = int(j2["fencing_token"])
    assert t2 > t1
    await claiming_service.complete_failure(job_id, t2, "w2", "x")

    replayed = await claiming_service.replay_dlq(tenant, job_id)
    assert replayed["status"] == "pending"
    assert replayed["fencing_token"] == t2  # unchanged until next claim

    j3 = await claiming_service.claim_next_job("w3")
    assert j3 is not None
    assert int(j3["fencing_token"]) > t2
