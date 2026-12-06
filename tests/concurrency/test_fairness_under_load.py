"""Concurrency: SFQ fairness 1:1:3, priority isolation, solo capacity, CAS contention."""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service


@pytest.mark.asyncio
async def test_weights_1_1_3_within_five_points_over_1000() -> None:
    db = get_db()
    tenants = {
        tid: await db.tenants.find_one({"_id": tid})
        for tid in ("tenant-alpha", "tenant-beta", "tenant-gamma")
    }
    for t in tenants.values():
        assert t is not None
        for i in range(400):
            await jobs_service.create_job(t, JobCreate(type="echo", payload={"i": i}))

    counts: Counter[str] = Counter()
    for i in range(1000):
        job = await claiming_service.claim_next_job(f"w-{i % 3}")
        assert job is not None
        counts[str(job["tenant_id"])] += 1

    total = sum(counts.values())
    shares = {k: 100.0 * v / total for k, v in counts.items()}
    assert abs(shares["tenant-alpha"] - 20) <= 5
    assert abs(shares["tenant-beta"] - 20) <= 5
    assert abs(shares["tenant-gamma"] - 60) <= 5


@pytest.mark.asyncio
async def test_priority_cannot_bypass_fairness_across_tenants() -> None:
    db = get_db()
    alpha = await db.tenants.find_one({"_id": "tenant-alpha"})
    beta = await db.tenants.find_one({"_id": "tenant-beta"})
    assert alpha and beta
    for i in range(50):
        await jobs_service.create_job(alpha, JobCreate(type="echo", payload={"i": i}, priority=9))
        await jobs_service.create_job(beta, JobCreate(type="echo", payload={"i": i}, priority=0))

    picks: list[str] = []
    for i in range(40):
        job = await claiming_service.claim_next_job(f"fair-{i}")
        assert job is not None
        picks.append(str(job["tenant_id"]))

    # Equal weights: priority must not let alpha monopolize early window.
    assert picks.count("tenant-beta") >= 10
    assert picks.count("tenant-alpha") >= 10


@pytest.mark.asyncio
async def test_solo_tenant_uses_all_capacity() -> None:
    db = get_db()
    alpha = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert alpha is not None
    for i in range(30):
        await jobs_service.create_job(alpha, JobCreate(type="echo", payload={"i": i}))

    claimed = 0
    for i in range(30):
        job = await claiming_service.claim_next_job(f"solo-{i}")
        assert job is not None
        assert str(job["tenant_id"]) == "tenant-alpha"
        claimed += 1
    assert claimed == 30


@pytest.mark.asyncio
async def test_concurrent_sfq_updates_remain_consistent() -> None:
    db = get_db()
    tenants = [
        await db.tenants.find_one({"_id": tid})
        for tid in ("tenant-alpha", "tenant-beta", "tenant-gamma")
    ]
    assert all(t is not None for t in tenants)
    for idx, t in enumerate(tenants):
        assert t is not None
        for j in range(8):
            await jobs_service.create_job(t, JobCreate(type="echo", payload={"t": idx, "j": j}))

    async def claim_one(wid: str) -> str | None:
        job = await claiming_service.claim_next_job(wid)
        return str(job["_id"]) if job else None

    results = await asyncio.gather(*[claim_one(f"cas-{i}") for i in range(24)])
    ids = [r for r in results if r is not None]
    assert len(ids) == 24
    assert len(set(ids)) == 24
