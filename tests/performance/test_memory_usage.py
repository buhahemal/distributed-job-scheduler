"""Performance: memory growth and sustained claim loop sanity."""

from __future__ import annotations

import tracemalloc

import pytest

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import rss_mb


@pytest.mark.asyncio
async def test_sustained_claims_no_unbounded_memory_growth() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    tracemalloc.start()
    rss_before = rss_mb()
    snap1 = tracemalloc.take_snapshot()

    for i in range(200):
        await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"i": i}))
    for i in range(200):
        job = await claiming_service.claim_next_job(f"mem-{i}")
        assert job is not None
        await claiming_service.complete_success(
            str(job["_id"]), int(job["fencing_token"]), f"mem-{i}", {"ok": True}
        )

    snap2 = tracemalloc.take_snapshot()
    rss_after = rss_mb()
    tracemalloc.stop()

    # Current traced allocations should stay bounded for this workload.
    stats = snap2.compare_to(snap1, "lineno")
    top_growth = sum(s.size_diff for s in stats[:20] if s.size_diff > 0)
    print(
        f"\n[memory] rss_before={rss_before:.1f}MB rss_after={rss_after:.1f}MB "
        f"top_growth_bytes={top_growth}"
    )
    # Soft bound: less than ~50MB traced growth for 200 echo jobs.
    assert top_growth < 50 * 1024 * 1024
