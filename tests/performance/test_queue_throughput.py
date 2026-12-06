"""Performance: queue submission/completion throughput; stress workloads marked."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import fairness as fairness_service
from app.services import jobs as jobs_service
from tests.helpers import LatencyStats


async def _enqueue_and_drain(n: int) -> dict[str, float]:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
    await db.tenants.update_one(
        {"_id": "tenant-alpha"},
        {"$set": {"has_ready_now": False, "virtual_time": 0.0, "ready_seq": 0}},
    )

    body = JobCreate(type="echo", payload={"bulk": True})
    t_submit0 = time.perf_counter()
    if n >= 1000:
        # Bulk path for large stress runs (same documents, fewer round-trips).
        from app.db import get_db_now

        now = await get_db_now(db)
        docs = [
            await jobs_service.build_job_doc(
                db,
                tenant_id="tenant-alpha",
                body=body.model_copy(update={"payload": {"i": i}}),
                now=now,
            )
            for i in range(n)
        ]
        # Chunk inserts to keep BSON batch sizes reasonable.
        chunk = 1000
        for start in range(0, n, chunk):
            await db.jobs.insert_many(docs[start : start + chunk])
        await fairness_service.on_jobs_enqueued_batch(db, "tenant-alpha", docs, now=now)
    else:
        for i in range(n):
            await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"i": i}))
    submit_s = time.perf_counter() - t_submit0

    claim_stats = LatencyStats()
    t_drain0 = time.perf_counter()
    done = 0
    # Use concurrent claimers for large N to reflect multi-worker drain capacity.
    claimers = 1 if n < 1000 else 16

    async def drain_worker(wid: str) -> int:
        local = 0
        while True:
            t0 = time.perf_counter()
            job = await claiming_service.claim_next_job(wid)
            claim_stats.record(t0)
            if job is None:
                return local
            await claiming_service.complete_success(
                str(job["_id"]), int(job["fencing_token"]), wid, {"ok": True}
            )
            local += 1

    if claimers == 1:
        done = await drain_worker("q-0")
    else:
        counts = await asyncio.gather(*[drain_worker(f"q-{i}") for i in range(claimers)])
        done = sum(counts)
    drain_s = time.perf_counter() - t_drain0
    assert done == n
    summary = claim_stats.summary()
    return {
        "n": float(n),
        "submit_per_s": n / max(submit_s, 1e-9),
        "complete_per_s": n / max(drain_s, 1e-9),
        "p50_ms": summary["p50_ms"],
        "p95_ms": summary["p95_ms"],
        "p99_ms": summary["p99_ms"],
    }


@pytest.mark.asyncio
async def test_queue_throughput_100() -> None:
    metrics = await _enqueue_and_drain(100)
    print(f"\n[queue-100] {metrics}")
    assert metrics["complete_per_s"] > 1.0


@pytest.mark.stress
@pytest.mark.asyncio
async def test_queue_throughput_1000() -> None:
    metrics = await _enqueue_and_drain(1000)
    print(f"\n[queue-1000] {metrics}")
    assert metrics["complete_per_s"] > 1.0


@pytest.mark.stress
@pytest.mark.asyncio
async def test_queue_throughput_10000() -> None:
    metrics = await _enqueue_and_drain(10_000)
    print(f"\n[queue-10000] {metrics}")
    assert metrics["complete_per_s"] > 1.0


@pytest.mark.stress
@pytest.mark.asyncio
async def test_queue_throughput_50000() -> None:
    metrics = await _enqueue_and_drain(50_000)
    print(f"\n[queue-50000] {metrics}")
    assert metrics["complete_per_s"] > 0.5
