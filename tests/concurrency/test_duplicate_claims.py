"""Concurrency: barrier-synchronized claims and expired-lease reclaim races."""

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
async def test_barrier_synchronized_claims_no_duplicates() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    for round_i in range(20):
        await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
        await db.tenants.update_one(
            {"_id": "tenant-alpha"},
            {"$set": {"has_ready_now": False, "virtual_time": 0.0, "ready_seq": 0}},
        )
        n = 10
        for i in range(n):
            await jobs_service.create_job(
                tenant, JobCreate(type="echo", payload={"r": round_i, "i": i})
            )

        barrier = asyncio.Barrier(20)
        claimed: list[str] = []
        lock = asyncio.Lock()

        async def claimer(
            wid: str,
            *,
            _barrier: asyncio.Barrier = barrier,
            _lock: asyncio.Lock = lock,
            _claimed: list[str] = claimed,
        ) -> None:
            await _barrier.wait()
            job = await claiming_service.claim_next_job(wid)
            if job is None:
                return
            await claiming_service.complete_success(
                str(job["_id"]), int(job["fencing_token"]), wid, {"ok": True}
            )
            async with _lock:
                _claimed.append(str(job["_id"]))

        await asyncio.gather(*[claimer(f"b-{i}") for i in range(20)])
        while True:
            job = await claiming_service.claim_next_job("drain")
            if job is None:
                break
            await claiming_service.complete_success(
                str(job["_id"]), int(job["fencing_token"]), "drain", {"ok": True}
            )
            claimed.append(str(job["_id"]))

        assert len(claimed) == n
        assert len(set(claimed)) == n


@pytest.mark.asyncio
async def test_two_workers_race_same_expired_lease() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    for _ in range(20):
        await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
        await db.tenants.update_one(
            {"_id": "tenant-alpha"},
            {"$set": {"has_ready_now": False, "virtual_time": 0.0, "ready_seq": 0}},
        )
        doc = await jobs_service.create_job(
            tenant, JobCreate(type="sleep", payload={"seconds": 30}, max_attempts=5)
        )
        job = await claiming_service.claim_next_job("owner")
        assert job is not None
        expires = ensure_aware(job["lease_expires_at"])
        job_id = str(doc["_id"])

        async def past(*, _expires=expires) -> bool:
            return await get_db_now(db) >= _expires + timedelta(milliseconds=50)

        await wait_for(past, timeout=3.0)

        barrier = asyncio.Barrier(2)
        winners: list[str] = []

        async def reclaim(
            wid: str,
            *,
            _barrier: asyncio.Barrier = barrier,
            _job_id: str = job_id,
            _winners: list[str] = winners,
        ) -> None:
            await _barrier.wait()
            claimed = await claiming_service.claim_next_job(wid)
            if claimed is not None and str(claimed["_id"]) == _job_id:
                _winners.append(wid)

        await asyncio.gather(reclaim("r1"), reclaim("r2"))
        assert len(winners) == 1
        stored = await db.jobs.find_one({"_id": job_id})
        assert stored is not None
        assert stored["status"] == "running"
        assert stored["attempt_count"] == 2
