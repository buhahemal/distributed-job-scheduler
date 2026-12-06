"""Integration: lease assignment, heartbeat renewal, expiry, reclaim."""

from __future__ import annotations

from datetime import timedelta

import pytest

from app.config import get_settings
from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_heartbeat_renews_lease_before_expiry() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 5}, max_attempts=3)
    )
    job = await claiming_service.claim_next_job("hb-w")
    assert job is not None
    first_exp = ensure_aware(job["lease_expires_at"])
    settings = get_settings()
    assert settings.heartbeat_seconds <= settings.lease_seconds / 2 + 1e-9

    renewed = await claiming_service.heartbeat(str(job["_id"]), int(job["fencing_token"]), "hb-w")
    second_exp = ensure_aware(renewed["lease_expires_at"])
    assert second_exp >= first_exp

    # Before expiry another worker must not reclaim
    other = await claiming_service.claim_next_job("other")
    assert other is None


@pytest.mark.asyncio
async def test_lease_expires_and_single_worker_can_reclaim() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 30}, max_attempts=4)
    )
    job = await claiming_service.claim_next_job("owner")
    assert job is not None
    token1 = int(job["fencing_token"])
    expires = ensure_aware(job["lease_expires_at"])

    async def past() -> bool:
        return await get_db_now(db) >= expires + timedelta(milliseconds=50)

    await wait_for(past, timeout=3.0)

    # Reaper-free reclaim by the only remaining worker
    reclaimed = await claiming_service.claim_next_job("owner")
    assert reclaimed is not None
    assert str(reclaimed["_id"]) == str(doc["_id"])
    assert int(reclaimed["fencing_token"]) == token1 + 1
    assert int(reclaimed["attempt_count"]) == 2

    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.heartbeat(str(doc["_id"]), token1, "owner")
