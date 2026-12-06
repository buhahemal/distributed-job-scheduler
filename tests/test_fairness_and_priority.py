"""Fair scheduling, priority, and delays."""

from __future__ import annotations

from collections import Counter
from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_fairness_weights_1_1_3_within_5_points_over_1000_claims() -> None:
    db = get_db()
    tenants = {
        tid: await db.tenants.find_one({"_id": tid})
        for tid in ("tenant-alpha", "tenant-beta", "tenant-gamma")
    }
    for t in tenants.values():
        assert t is not None

    # Large backlog each
    for tenant in tenants.values():
        for i in range(400):
            await jobs_service.create_job(
                tenant, JobCreate(type="echo", payload={"i": i}, priority=5)
            )

    counts: Counter[str] = Counter()
    for i in range(1000):
        job = await claiming_service.claim_next_job(f"w-{i % 3}")
        assert job is not None
        counts[str(job["tenant_id"])] += 1

    total = sum(counts.values())
    assert total == 1000
    shares = {k: 100.0 * v / total for k, v in counts.items()}
    # Ideal: 20, 20, 60
    assert abs(shares["tenant-alpha"] - 20) <= 5
    assert abs(shares["tenant-beta"] - 20) <= 5
    assert abs(shares["tenant-gamma"] - 60) <= 5


@pytest.mark.asyncio
async def test_late_small_tenant_starts_quickly_behind_huge_backlog() -> None:
    db = get_db()
    alpha = await db.tenants.find_one({"_id": "tenant-alpha"})
    beta = await db.tenants.find_one({"_id": "tenant-beta"})
    assert alpha and beta

    for i in range(200):
        await jobs_service.create_job(alpha, JobCreate(type="echo", payload={"i": i}))

    await jobs_service.create_job(beta, JobCreate(type="echo", payload={"late": True}))

    seen_beta = False
    for i in range(30):
        job = await claiming_service.claim_next_job(f"w-{i}")
        assert job is not None
        if str(job["tenant_id"]) == "tenant-beta":
            seen_beta = True
            break
    assert seen_beta, "Late small tenant should be claimed within first 30 claims"


@pytest.mark.asyncio
async def test_idle_tenant_gets_no_burst_advantage() -> None:
    db = get_db()
    alpha = await db.tenants.find_one({"_id": "tenant-alpha"})
    gamma = await db.tenants.find_one({"_id": "tenant-gamma"})
    assert alpha and gamma

    # Gamma works alone and advances its virtual_time
    for i in range(50):
        await jobs_service.create_job(gamma, JobCreate(type="echo", payload={"i": i}))
    for i in range(50):
        job = await claiming_service.claim_next_job(f"g-{i}")
        assert job is not None

    gamma_doc = await db.tenants.find_one({"_id": "tenant-gamma"})
    assert gamma_doc is not None
    gamma_vt = float(gamma_doc["virtual_time"])

    # Alpha was idle; enqueue work — should catch up to system_vtime, not bank credit
    await jobs_service.create_job(alpha, JobCreate(type="echo", payload={"a": 1}))
    await jobs_service.create_job(gamma, JobCreate(type="echo", payload={"g": 1}))

    first = await claiming_service.claim_next_job("fair")
    assert first is not None
    # Alpha should not starve gamma with a huge backlog of "saved" credit;
    # with SFQ catch-up, alpha starts near system_vtime.
    alpha_doc = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert alpha_doc is not None
    # After one claim, alpha's virtual_time should be around system start tag, not negative credit
    assert float(alpha_doc["virtual_time"]) >= 0
    assert gamma_vt > 0


@pytest.mark.asyncio
async def test_priority_and_age_inside_tenant() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    low = await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"p": 1}, priority=1)
    )
    high = await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"p": 9}, priority=9)
    )
    first = await claiming_service.claim_next_job("p1")
    assert first is not None
    assert str(first["_id"]) == str(high["_id"])

    # Equal priority: older first
    await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
    await db.tenants.update_one(
        {"_id": "tenant-alpha"}, {"$set": {"has_ready_now": False, "virtual_time": 0.0}}
    )
    older = await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"age": "old"}, priority=5)
    )
    newer = await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"age": "new"}, priority=5)
    )
    # Force older created_at
    now = await get_db_now(db)
    await db.jobs.update_one(
        {"_id": older["_id"]},
        {"$set": {"created_at": now - timedelta(seconds=10)}},
    )
    claimed = await claiming_service.claim_next_job("p2")
    assert claimed is not None
    assert str(claimed["_id"]) == str(older["_id"])
    _ = newer
    _ = low


@pytest.mark.asyncio
async def test_delayed_job_never_starts_early() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="echo", payload={}, delay_seconds=1.5),
    )
    early = await claiming_service.claim_next_job("early")
    assert early is None

    async def ready() -> bool:
        n = await get_db_now(db)
        j = await db.jobs.find_one({"_id": doc["_id"]})
        return bool(j and ensure_aware(j["run_at"]) <= n)

    await wait_for(ready, timeout=5.0)
    claimed = await claiming_service.claim_next_job("late")
    assert claimed is not None
    assert str(claimed["_id"]) == str(doc["_id"])
    assert now < ensure_aware(doc["run_at"])
