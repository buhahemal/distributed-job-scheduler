"""Performance: claim latency percentiles and concurrency throughput."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import LatencyStats


@pytest.mark.asyncio
async def test_baseline_100_job_claim_latency() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    for i in range(100):
        await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"i": i}))

    stats = LatencyStats()
    started_all = time.perf_counter()
    claimed = 0
    while claimed < 100:
        t0 = time.perf_counter()
        job = await claiming_service.claim_next_job(f"perf-{claimed}")
        stats.record(t0)
        if job is None:
            break
        await claiming_service.complete_success(
            str(job["_id"]), int(job["fencing_token"]), f"perf-{claimed}", {"ok": True}
        )
        claimed += 1
    elapsed = time.perf_counter() - started_all
    summary = stats.summary()
    assert claimed == 100
    assert summary["p95_ms"] < 2_000
    claims_per_sec = claimed / max(elapsed, 1e-9)
    assert claims_per_sec > 1.0
    print(f"\n[baseline-100] claims/s={claims_per_sec:.1f} latency={summary}")


@pytest.mark.asyncio
async def test_fifty_claimer_throughput() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    n = 100
    for i in range(n):
        await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"i": i}))

    stats = LatencyStats()
    lock = asyncio.Lock()
    claimed_ids: list[str] = []

    async def claimer(wid: str) -> None:
        while True:
            t0 = time.perf_counter()
            job = await claiming_service.claim_next_job(wid)
            stats.record(t0)
            if job is None:
                return
            await claiming_service.complete_success(
                str(job["_id"]), int(job["fencing_token"]), wid, {"ok": True}
            )
            async with lock:
                claimed_ids.append(str(job["_id"]))
                if len(set(claimed_ids)) >= n:
                    return

    started = time.perf_counter()
    await asyncio.gather(*[claimer(f"c-{i}") for i in range(50)])
    elapsed = time.perf_counter() - started
    assert len(set(claimed_ids)) == n
    summary = stats.summary()
    print(
        f"\n[50-claimers-100] elapsed={elapsed:.2f}s claims/s={n / elapsed:.1f} latency={summary}"
    )
