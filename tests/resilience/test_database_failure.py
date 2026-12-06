"""Resilience: transient DB failures and idempotent retry under rate limits."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
from httpx import AsyncClient
from pymongo.errors import ConnectionFailure, NetworkTimeout

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from app.worker.runner import Worker
from tests.helpers import auth


@pytest.mark.asyncio
async def test_heartbeat_survives_transient_pymongo_error() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant,
        JobCreate(type="sleep", payload={"seconds": 0.4}, max_attempts=2, timeout_seconds=5),
    )
    worker = Worker()
    job = await claiming_service.claim_next_job(worker.worker_id)
    assert job is not None

    calls = {"n": 0}
    real_heartbeat = claiming_service.heartbeat

    async def flaky_heartbeat(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectionFailure("simulated blip")
        return await real_heartbeat(*args, **kwargs)

    with patch("app.services.claiming.heartbeat", side_effect=flaky_heartbeat):
        await worker._execute_job(job)

    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    assert stored["status"] == "succeeded"
    assert calls["n"] >= 1


@pytest.mark.asyncio
async def test_complete_success_pymongo_error_does_not_mark_failed() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant, JobCreate(type="echo", payload={"ok": True}, max_attempts=3)
    )
    worker = Worker()
    job = await claiming_service.claim_next_job(worker.worker_id)
    assert job is not None

    with patch(
        "app.services.claiming.complete_success",
        AsyncMock(side_effect=NetworkTimeout("lost reply")),
    ):
        await worker._execute_job(job)

    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    # Must remain running (lease will expire) — never incorrectly dead/pending-failed.
    assert stored["status"] == "running"
    assert stored.get("last_error") is None


@pytest.mark.asyncio
async def test_idempotent_retry_bypasses_rate_limit_429(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    await db.tenants.update_one(
        {"_id": "tenant-alpha"},
        {"$set": {"rate_limit_per_sec": 1}},
    )
    headers = auth({"Idempotency-Key": "retry-after-timeout"}, keys["tenant-alpha"])
    r1 = await client.post(
        "/jobs",
        headers=headers,
        json={"type": "echo", "payload": {"n": 1}},
    )
    assert r1.status_code == 201
    job_id = r1.json()["id"]

    # Saturate rate window with a different key
    r_extra = await client.post(
        "/jobs",
        headers=auth({"Idempotency-Key": "other"}, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {"n": 2}},
    )
    assert r_extra.status_code == 429

    # Retrying the original idempotent key must still return the existing job.
    r2 = await client.post(
        "/jobs",
        headers=headers,
        json={"type": "echo", "payload": {"n": 1}},
    )
    assert r2.status_code == 201
    assert r2.json()["id"] == job_id
