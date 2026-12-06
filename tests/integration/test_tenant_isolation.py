"""Integration: tenant isolation, auth, cross-tenant dependency rejection."""

from __future__ import annotations

import pytest
from httpx import AsyncClient

from app.auth import hash_api_key
from app.db import get_db
from tests.helpers import auth


@pytest.mark.asyncio
async def test_auth_and_hashed_keys(client: AsyncClient, keys: dict[str, str]) -> None:
    assert (await client.get("/jobs")).status_code == 401
    assert (await client.get("/jobs", headers={"X-API-Key": "bad"})).status_code == 401
    tenant = await get_db().tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    assert "api_key" not in tenant
    assert tenant["api_key_hash"] == hash_api_key(keys["tenant-alpha"])


@pytest.mark.asyncio
async def test_cross_tenant_resources_return_404(client: AsyncClient, keys: dict[str, str]) -> None:
    created = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    job_id = created.json()["id"]
    sched = await client.post(
        "/schedules",
        headers=auth(None, keys["tenant-alpha"]),
        json={"cron": "*/10 * * * *", "job_template": {"type": "echo", "payload": {}}},
    )
    sched_id = sched.json()["id"]

    for method, path in [
        ("get", f"/jobs/{job_id}"),
        ("post", f"/jobs/{job_id}/cancel"),
        ("post", f"/dlq/{job_id}/replay"),
        ("delete", f"/schedules/{sched_id}"),
    ]:
        r = await getattr(client, method)(path, headers=auth(None, keys["tenant-beta"]))
        assert r.status_code == 404, path

    jobs = await client.get("/jobs", headers=auth(None, keys["tenant-beta"]))
    assert all(j["id"] != job_id for j in jobs.json()["items"])
    schedules = await client.get("/schedules", headers=auth(None, keys["tenant-beta"]))
    assert all(s["id"] != sched_id for s in schedules.json())
    stats = await client.get("/stats", headers=auth(None, keys["tenant-beta"]))
    assert stats.status_code == 200
    audit = await client.get("/audit", headers=auth(None, keys["tenant-beta"]))
    assert all(e.get("job_id") != job_id for e in audit.json()["items"])


@pytest.mark.asyncio
async def test_cross_tenant_depends_on_rejected(client: AsyncClient, keys: dict[str, str]) -> None:
    parent = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    parent_id = parent.json()["id"]
    r = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-beta"]),
        json={"type": "echo", "payload": {}, "depends_on": [parent_id]},
    )
    assert r.status_code == 422
