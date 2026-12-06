"""Idempotency-Key creates exactly one job under concurrency."""

from __future__ import annotations

import asyncio

import pytest
from httpx import AsyncClient

from tests.helpers import auth


@pytest.mark.asyncio
async def test_idempotency_key_20_concurrent_creates_one_job(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    for round_i in range(20):
        key = f"idem-{round_i}"

        async def create_once(k: str = key, r_i: int = round_i) -> str:
            r = await client.post(
                "/jobs",
                headers=auth({"Idempotency-Key": k}, keys["tenant-alpha"]),
                json={"type": "echo", "payload": {"round": r_i}},
            )
            assert r.status_code == 201
            return r.json()["id"]

        ids = await asyncio.gather(*[create_once() for _ in range(20)])
        assert len(set(ids)) == 1
