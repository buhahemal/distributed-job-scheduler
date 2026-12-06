"""Section 11 bonus features."""

from __future__ import annotations

from collections import Counter

import pytest
from httpx import AsyncClient

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import auth


@pytest.mark.asyncio
async def test_metrics_and_audit_endpoints(client: AsyncClient, keys: dict[str, str]) -> None:
    await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"m": 1}},
    )
    m = await client.get("/metrics", headers=auth(None, keys["tenant-alpha"]))
    assert m.status_code == 200
    body = m.json()
    assert "queue_depth_by_tenant" in body
    assert "claim_rate" in body

    a = await client.get("/audit", headers=auth(None, keys["tenant-alpha"]))
    assert a.status_code == 200
    assert len(a.json()["items"]) >= 1


@pytest.mark.asyncio
async def test_job_cost_affects_sfq_shares() -> None:
    db = get_db()
    alpha = await db.tenants.find_one({"_id": "tenant-alpha"})
    beta = await db.tenants.find_one({"_id": "tenant-beta"})
    assert alpha and beta
    # Equal weights; alpha jobs cost 5, beta cost 1 -> alpha should get fewer claims
    for i in range(100):
        await jobs_service.create_job(alpha, JobCreate(type="echo", payload={"i": i}, cost=5))
        await jobs_service.create_job(beta, JobCreate(type="echo", payload={"i": i}, cost=1))

    counts: Counter[str] = Counter()
    for i in range(100):
        job = await claiming_service.claim_next_job(f"cost-{i}")
        assert job is not None
        counts[str(job["tenant_id"])] += 1

    # Beta should receive more claims than alpha because alpha costs more
    assert counts["tenant-beta"] > counts["tenant-alpha"]


@pytest.mark.asyncio
async def test_per_tenant_rate_limit_429(client: AsyncClient, keys: dict[str, str]) -> None:
    db = get_db()
    await db.tenants.update_one(
        {"_id": "tenant-alpha"},
        {"$set": {"rate_limit_per_sec": 2}},
    )
    # First two ok
    for i in range(2):
        r = await client.post(
            "/jobs",
            headers=auth(None, keys["tenant-alpha"]),
            json={"type": "echo", "payload": {"i": i}},
        )
        assert r.status_code == 201
    r = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"i": 99}},
    )
    assert r.status_code == 429
