"""Resilience: end-to-end zombie worker discard after reclaim."""

from __future__ import annotations

from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_frozen_worker_discards_result_after_reclaim() -> None:
    """
    Worker A claims then freezes (no heartbeats). After lease expiry Worker B
    reclaims and succeeds. Worker's A stale heartbeat/success/failure are rejected.
    """
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant,
        JobCreate(
            type="sleep",
            payload={"seconds": 30},
            max_attempts=5,
            timeout_seconds=60,
        ),
    )

    job_a = await claiming_service.claim_next_job("zombie-a")
    assert job_a is not None
    job_id = str(job_a["_id"])
    token1 = int(job_a["fencing_token"])
    expires = ensure_aware(job_a["lease_expires_at"])

    # Freeze: do not heartbeat. Wait for DB lease expiry.
    async def past() -> bool:
        return await get_db_now(db) >= expires + timedelta(milliseconds=50)

    await wait_for(past, timeout=3.0)

    job_b = await claiming_service.claim_next_job("zombie-b")
    assert job_b is not None
    assert str(job_b["_id"]) == job_id
    token2 = int(job_b["fencing_token"])
    assert token2 == token1 + 1
    await claiming_service.complete_success(job_id, token2, "zombie-b", {"winner": "b"})

    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.heartbeat(job_id, token1, "zombie-a")
    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.complete_success(job_id, token1, "zombie-a", {"winner": "a"})
    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.complete_failure(job_id, token1, "zombie-a", "late fail")

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "succeeded"
    assert stored["result"] == {"winner": "b"}
    assert stored["fencing_token"] == token2
