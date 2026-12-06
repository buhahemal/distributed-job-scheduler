"""Atomic claiming and lease expiry."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_50_concurrent_claimers_claim_each_job_once() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    for round_i in range(20):
        await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
        await db.tenants.update_one(
            {"_id": "tenant-alpha"},
            {"$set": {"has_ready_now": False, "virtual_time": 0.0}},
        )
        n = 25
        for i in range(n):
            await jobs_service.create_job(
                tenant,
                JobCreate(type="echo", payload={"i": i, "round": round_i}),
            )

        claimed: list[str] = []
        lock = asyncio.Lock()

        async def claimer(
            worker_id: str,
            _lock: asyncio.Lock = lock,
            _claimed: list[str] = claimed,
        ) -> None:
            job = await claiming_service.claim_next_job(worker_id)
            if job is not None:
                # Complete immediately so short test leases cannot cause reclaim races.
                await claiming_service.complete_success(
                    str(job["_id"]),
                    int(job["fencing_token"]),
                    worker_id,
                    {"ok": True},
                )
                async with _lock:
                    _claimed.append(str(job["_id"]))

        await asyncio.gather(*[claimer(f"c-{i}") for i in range(50)])
        # Drain remaining
        while True:
            job = await claiming_service.claim_next_job("drainer")
            if job is None:
                break
            await claiming_service.complete_success(
                str(job["_id"]),
                int(job["fencing_token"]),
                "drainer",
                {"ok": True},
            )
            claimed.append(str(job["_id"]))

        assert len(claimed) == n
        assert len(set(claimed)) == n


@pytest.mark.asyncio
async def test_lease_expiry_allows_reclaim_only_after_expiry() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 10}, max_attempts=3)
    )

    job = await claiming_service.claim_next_job("worker-a")
    assert job is not None
    assert str(job["_id"]) == str(doc["_id"])
    token1 = job["fencing_token"]
    expires = job["lease_expires_at"]

    # Before expiry: another worker must not claim
    now = await get_db_now(db)
    expires_aware = ensure_aware(expires)
    assert expires_aware > now
    other = await claiming_service.claim_next_job("worker-b")
    assert other is None

    async def ready() -> bool:
        n = await get_db_now(db)
        return n >= expires_aware + timedelta(milliseconds=50)

    await wait_for(ready, timeout=3.0)

    reclaimed = await claiming_service.claim_next_job("worker-b")
    assert reclaimed is not None
    assert str(reclaimed["_id"]) == str(doc["_id"])
    assert reclaimed["fencing_token"] == token1 + 1
    assert reclaimed["attempt_count"] == 2
