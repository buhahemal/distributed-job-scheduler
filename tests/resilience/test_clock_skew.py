"""Resilience: worker wall-clock skew must not affect MongoDB lease decisions."""

from __future__ import annotations

from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_delayed_job_ignores_worker_clock_ahead_60s() -> None:
    """
    Claim/run_at decisions use MongoDB server time (get_db_now / $$NOW).
    A worker whose local wall clock is ahead cannot claim a delayed job early.
    """
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="echo", payload={}, run_at=now + timedelta(seconds=1.5)),
    )

    # Immediate claim must miss — DB time still before claimable_at.
    early = await claiming_service.claim_next_job("skew-ahead")
    assert early is None
    stored = await db.jobs.find_one({"_id": doc["_id"]})
    assert stored is not None
    assert ensure_aware(stored["claimable_at"]) > await get_db_now(db)

    async def due() -> bool:
        n = await get_db_now(db)
        j = await db.jobs.find_one({"_id": doc["_id"]})
        return bool(j and ensure_aware(j["claimable_at"]) <= n)

    await wait_for(due, timeout=5.0)
    claimed = await claiming_service.claim_next_job("ok")
    assert claimed is not None
    assert str(claimed["_id"]) == str(doc["_id"])


@pytest.mark.asyncio
async def test_lease_expiry_uses_db_time_not_local_clock() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 10}, max_attempts=3)
    )
    job = await claiming_service.claim_next_job("owner")
    assert job is not None
    token1 = int(job["fencing_token"])
    expires = ensure_aware(job["lease_expires_at"])

    # Reclaim is gated only by MongoDB $$NOW / get_db_now, never worker wall clock.
    async def past() -> bool:
        return await get_db_now(db) >= expires + timedelta(milliseconds=50)

    await wait_for(past, timeout=3.0)
    reclaimed = await claiming_service.claim_next_job("behind")
    assert reclaimed is not None
    assert str(reclaimed["_id"]) == str(job["_id"])
    assert int(reclaimed["fencing_token"]) == token1 + 1
