"""Unit: Idempotency-Key normalization and tenant isolation rules."""

from __future__ import annotations

import pytest
from httpx import AsyncClient

from tests.helpers import auth


@pytest.mark.asyncio
async def test_idempotency_key_trim_and_bounds(client: AsyncClient, keys: dict[str, str]) -> None:
    r_empty = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": "   "}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    assert r_empty.status_code == 422

    r_long = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": "k" * 257}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    assert r_long.status_code == 422

    key = "  trim-me  "
    r1 = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": key}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"n": 1}},
    )
    r2 = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": "trim-me"}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"n": 1}},
    )
    assert r1.status_code == 201
    assert r2.status_code == 201
    assert r1.json()["id"] == r2.json()["id"]


@pytest.mark.asyncio
async def test_same_key_different_tenants_independent(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    shared = "shared-key-across-tenants"
    a = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": shared}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"t": "a"}},
    )
    b = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": shared}, keys["tenant-beta"]),
        json={"type": "echo", "payload": {"t": "b"}},
    )
    assert a.status_code == 201 and b.status_code == 201
    assert a.json()["id"] != b.json()["id"]
    assert a.json()["tenant_id"] == "tenant-alpha"
    assert b.json()["tenant_id"] == "tenant-beta"


@pytest.mark.asyncio
async def test_different_keys_identical_payload_create_two(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    payload = {"same": True}
    r1 = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": "k1"}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": payload},
    )
    r2 = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": "k2"}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": payload},
    )
    assert r1.json()["id"] != r2.json()["id"]
