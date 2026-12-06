"""Retries, backoff/jitter, PermanentError, timeout, DLQ, replay."""

from __future__ import annotations

import random

import pytest
from httpx import AsyncClient

from app.db import get_db
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from app.services.claiming import compute_backoff_seconds
from tests.helpers import auth, wait_for


def test_backoff_formula_and_jitter_bounds() -> None:
    rng = random.Random(0)  # noqa: S311 # nosec B311
    for attempt in range(1, 8):
        for _ in range(50):
            delay = compute_backoff_seconds(attempt, base=2.0, cap=300.0, rng=rng)
            raw = min(300.0, 2.0 * (2 ** (attempt - 1)))
            assert 0.5 * raw <= delay <= raw + 1e-9


@pytest.mark.asyncio
async def test_permanent_error_skips_retries() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant,
        JobCreate(
            type="fail",
            payload={"permanent": True, "message": "nope"},
            max_attempts=5,
        ),
    )
    job = await claiming_service.claim_next_job("w1")
    assert job is not None
    await claiming_service.complete_failure(
        str(job["_id"]),
        int(job["fencing_token"]),
        "w1",
        "nope",
        permanent=True,
    )
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    assert stored["status"] == "dead"
    assert stored["attempt_count"] == 1


@pytest.mark.asyncio
async def test_retries_then_dlq_and_idempotent_replay(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant,
        JobCreate(type="fail", payload={"message": "boom"}, max_attempts=2),
    )
    job_id = str(doc["_id"])

    for worker in ("w1", "w2"):
        job = await wait_for(
            lambda w=worker: claiming_service.claim_next_job(w),
            timeout=5.0,
        )
        assert job is not None
        await claiming_service.complete_failure(
            str(job["_id"]),
            int(job["fencing_token"]),
            worker,
            "boom",
        )

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "dead"
    assert len(stored["errors"]) >= 2

    r1 = await client.post(f"/dlq/{job_id}/replay", headers=auth(None, keys["tenant-alpha"]))
    assert r1.status_code == 200
    assert r1.json()["status"] == "pending"
    assert r1.json()["attempt_count"] == 0
    token_before = r1.json()["fencing_token"]

    r2 = await client.post(f"/dlq/{job_id}/replay", headers=auth(None, keys["tenant-alpha"]))
    assert r2.status_code == 200  # safe repeat
    assert r2.json()["id"] == job_id

    r3 = await client.post(
        f"/dlq/{job_id}/replay",
        headers=auth(None, keys["tenant-beta"]),
    )
    assert r3.status_code == 404

    # Non-dead returns 409 after we succeed it? claim and succeed first
    job = await claiming_service.claim_next_job("replay-claimer")
    assert job is not None
    assert int(job["fencing_token"]) > token_before
    await claiming_service.complete_success(
        job_id, int(job["fencing_token"]), "replay-claimer", {"ok": True}
    )
    r4 = await client.post(f"/dlq/{job_id}/replay", headers=auth(None, keys["tenant-alpha"]))
    assert r4.status_code == 409


@pytest.mark.asyncio
async def test_timeout_treated_as_failure() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant,
        JobCreate(
            type="sleep",
            payload={"seconds": 10},
            max_attempts=2,
            timeout_seconds=1,
        ),
    )
    # Simulate worker timeout path via complete_failure
    job = await claiming_service.claim_next_job("timeout-w")
    assert job is not None
    await claiming_service.complete_failure(
        str(job["_id"]),
        int(job["fencing_token"]),
        "timeout-w",
        "Job exceeded timeout_seconds=1",
    )
    stored = await db.jobs.find_one({"_id": job["_id"]})
    assert stored is not None
    assert stored["status"] == "pending"
    assert stored["attempt_count"] == 1
