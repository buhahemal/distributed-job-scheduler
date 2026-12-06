"""Tenant isolation, auth, validation, pagination."""

from __future__ import annotations

import pytest
from httpx import AsyncClient

from app.auth import hash_api_key
from app.db import get_db
from tests.helpers import auth


@pytest.mark.asyncio
async def test_missing_api_key_returns_401(client: AsyncClient) -> None:
    r = await client.get("/jobs")
    assert r.status_code == 401


@pytest.mark.asyncio
async def test_bad_api_key_returns_401(client: AsyncClient) -> None:
    r = await client.get("/jobs", headers={"X-API-Key": "nope"})
    assert r.status_code == 401


@pytest.mark.asyncio
async def test_api_keys_are_hashed_not_plaintext(keys: dict[str, str]) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    assert "api_key" not in tenant
    assert tenant["api_key_hash"] == hash_api_key(keys["tenant-alpha"])
    assert keys["tenant-alpha"] not in str(tenant)


@pytest.mark.asyncio
async def test_cross_tenant_job_access_returns_404(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    created = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"x": 1}},
    )
    assert created.status_code == 201
    job_id = created.json()["id"]

    for method, path in [
        ("get", f"/jobs/{job_id}"),
        ("post", f"/jobs/{job_id}/cancel"),
        ("post", f"/dlq/{job_id}/replay"),
    ]:
        r = await getattr(client, method)(path, headers=auth(None, keys["tenant-beta"]))
        assert r.status_code == 404, path

    listed = await client.get("/jobs", headers=auth(None, keys["tenant-beta"]))
    assert listed.status_code == 200
    assert all(j["id"] != job_id for j in listed.json()["items"])


@pytest.mark.asyncio
async def test_guessing_unknown_job_id_returns_404(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    r = await client.get(
        "/jobs/00000000-0000-0000-0000-000000000000",
        headers=auth(None, keys["tenant-alpha"]),
    )
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_payload_over_64kb_returns_422(client: AsyncClient, keys: dict[str, str]) -> None:
    big = {"data": "x" * (65 * 1024)}
    r = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": big},
    )
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_cursor_pagination(client: AsyncClient, keys: dict[str, str]) -> None:
    for i in range(5):
        r = await client.post(
            "/jobs",
            headers=auth(None, keys["tenant-alpha"]),
            json={"type": "echo", "payload": {"i": i}},
        )
        assert r.status_code == 201

    page1 = await client.get(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        params={"limit": 2},
    )
    assert page1.status_code == 200
    body1 = page1.json()
    assert len(body1["items"]) == 2
    assert body1["next_cursor"]

    page2 = await client.get(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        params={"limit": 2, "cursor": body1["next_cursor"]},
    )
    ids1 = {j["id"] for j in body1["items"]}
    ids2 = {j["id"] for j in page2.json()["items"]}
    assert ids1.isdisjoint(ids2)


@pytest.mark.asyncio
async def test_health_and_stats(client: AsyncClient, keys: dict[str, str]) -> None:
    h = await client.get("/health")
    assert h.status_code == 200
    assert h.json()["database"] == "up"

    await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    s = await client.get("/stats", headers=auth(None, keys["tenant-alpha"]))
    assert s.status_code == 200
    assert s.json()["counts"]["pending"] >= 1
