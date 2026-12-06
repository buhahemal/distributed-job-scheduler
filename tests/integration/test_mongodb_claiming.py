"""Integration: atomic claim pipeline, index usage, priority/age/delay."""

from __future__ import annotations

from datetime import timedelta

import pytest

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import wait_for


@pytest.mark.asyncio
async def test_claim_uses_idx_jobs_claim_ixscan() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(tenant, JobCreate(type="echo", payload={"x": 1}))
    now = await get_db_now(db)
    cursor = db.jobs.find(
        {
            "tenant_id": "tenant-alpha",
            "is_claimable": True,
            "claimable_at": {"$lte": now},
        }
    ).sort([("priority", -1), ("claimable_at", 1), ("created_at", 1)])
    explanation = dict(await cursor.explain())
    winning = explanation.get("queryPlanner", {}).get("winningPlan", {})
    stages: list[str] = []

    def walk(node: dict) -> None:
        if not isinstance(node, dict):
            return
        if "stage" in node:
            stages.append(str(node["stage"]))
        if "inputStage" in node:
            walk(node["inputStage"])
        for child in node.get("inputStages", []) or []:
            walk(child)

    walk(winning)
    assert "IXSCAN" in stages
    assert "COLLSCAN" not in stages


@pytest.mark.asyncio
async def test_priority_then_age_inside_tenant() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    low = await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"p": 1}, priority=1)
    )
    high = await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"p": 9}, priority=9)
    )
    first = await claiming_service.claim_next_job("prio-w")
    assert first is not None
    assert str(first["_id"]) == str(high["_id"])
    _ = low


@pytest.mark.asyncio
async def test_delayed_job_never_claimable_early() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="echo", payload={}, run_at=now + timedelta(seconds=1.2)),
    )
    assert await claiming_service.claim_next_job("early") is None

    async def due() -> bool:
        j = await db.jobs.find_one({"_id": doc["_id"]})
        n = await get_db_now(db)
        return bool(j and ensure_aware(j["claimable_at"]) <= n)

    await wait_for(due, timeout=5.0)
    claimed = await claiming_service.claim_next_job("on-time")
    assert claimed is not None
    assert str(claimed["_id"]) == str(doc["_id"])
    assert claimed["attempt_count"] == 1
    assert claimed["fencing_token"] == 1
