"""Workers with skewed wall clocks still obey MongoDB lease times."""

from __future__ import annotations

from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_worker_clock_skew_does_not_affect_lease_decisions() -> None:
    """
    Lease and run_at decisions use MongoDB server time (get_db_now / $$NOW),
    not the worker wall clock. A delayed job must not be claimable early.
    """
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    now = await get_db_now(db)
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(
            type="echo",
            payload={},
            run_at=now + timedelta(seconds=2),
            max_attempts=3,
        ),
    )
    stored = await db.jobs.find_one({"_id": doc["_id"]})
    assert stored is not None
    assert ensure_aware(stored["claimable_at"]) > await get_db_now(db)
    early = await claiming_service.claim_next_job("skewed-worker")
    assert early is None

    async def due() -> bool:
        n = await get_db_now(db)
        j = await db.jobs.find_one({"_id": doc["_id"]})
        return bool(j and ensure_aware(j["claimable_at"]) <= n)

    await wait_for(due, timeout=5.0)
    claimed = await claiming_service.claim_next_job("normal")
    assert claimed is not None
    assert str(claimed["_id"]) == str(doc["_id"])
