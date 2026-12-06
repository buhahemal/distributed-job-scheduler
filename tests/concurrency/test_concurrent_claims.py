"""Concurrency: multi-worker claim races across 1/10/100/1000 jobs, 20+ rounds."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

import pytest

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import LatencyStats


@dataclass
class ClaimRoundStats:
    created: int = 0
    claims: int = 0
    unique: int = 0
    duplicates: int = 0
    lost: int = 0
    latencies: LatencyStats = field(default_factory=LatencyStats)


async def _run_claim_round(n_jobs: int, n_claimers: int) -> ClaimRoundStats:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
    await db.tenants.update_one(
        {"_id": "tenant-alpha"},
        {"$set": {"has_ready_now": False, "virtual_time": 0.0, "ready_seq": 0}},
    )
    for i in range(n_jobs):
        await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"i": i}))

    claimed: list[str] = []
    lock = asyncio.Lock()
    stats = ClaimRoundStats(created=n_jobs)

    async def claimer(worker_id: str) -> None:
        started = time.perf_counter()
        job = await claiming_service.claim_next_job(worker_id)
        stats.latencies.record(started)
        if job is None:
            return
        await claiming_service.complete_success(
            str(job["_id"]), int(job["fencing_token"]), worker_id, {"ok": True}
        )
        async with lock:
            claimed.append(str(job["_id"]))

    await asyncio.gather(*[claimer(f"c-{i}") for i in range(n_claimers)])
    # Drain remaining
    while True:
        started = time.perf_counter()
        job = await claiming_service.claim_next_job("drainer")
        stats.latencies.record(started)
        if job is None:
            break
        await claiming_service.complete_success(
            str(job["_id"]), int(job["fencing_token"]), "drainer", {"ok": True}
        )
        claimed.append(str(job["_id"]))

    stats.claims = len(claimed)
    stats.unique = len(set(claimed))
    stats.duplicates = stats.claims - stats.unique
    succeeded = await db.jobs.count_documents({"tenant_id": "tenant-alpha", "status": "succeeded"})
    stats.lost = n_jobs - succeeded
    return stats


@pytest.mark.asyncio
async def test_one_job_three_workers_twenty_rounds() -> None:
    for _ in range(20):
        stats = await _run_claim_round(n_jobs=1, n_claimers=3)
        assert stats.claims == 1
        assert stats.unique == 1
        assert stats.duplicates == 0
        assert stats.lost == 0


@pytest.mark.asyncio
async def test_ten_jobs_three_workers_twenty_rounds() -> None:
    for _ in range(20):
        stats = await _run_claim_round(n_jobs=10, n_claimers=3)
        assert stats.unique == 10
        assert stats.duplicates == 0
        assert stats.lost == 0


@pytest.mark.asyncio
async def test_hundred_jobs_and_fifty_claimers_twenty_rounds() -> None:
    for _ in range(20):
        stats = await _run_claim_round(n_jobs=100, n_claimers=50)
        assert stats.unique == 100
        assert stats.duplicates == 0
        assert stats.lost == 0


@pytest.mark.asyncio
async def test_thousand_jobs_multiple_workers() -> None:
    stats = await _run_claim_round(n_jobs=1000, n_claimers=50)
    assert stats.unique == 1000
    assert stats.duplicates == 0
    assert stats.lost == 0
    summary = stats.latencies.summary()
    assert summary["count"] >= 1000
    # Soft sanity: claims should complete in reasonable latency for local Mongo.
    assert summary["p99_ms"] < 5_000
