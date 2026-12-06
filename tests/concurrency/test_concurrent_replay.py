"""Concurrency: concurrent DLQ replay and error history truncation."""

from __future__ import annotations

import asyncio

import pytest
from httpx import AsyncClient

from app.db import ensure_aware, get_db, get_db_now
from app.models import JobCreate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from tests.helpers import auth, wait_for


async def _wait_claimable(job_id: str) -> None:
    async def ready() -> bool:
        j = await get_db().jobs.find_one({"_id": job_id})
        if not j:
            return False
        if j["status"] == "dead":
            return True
        if j["status"] != "pending" or not j.get("is_claimable"):
            return False
        return ensure_aware(j["claimable_at"]) <= await get_db_now()

    await wait_for(ready, timeout=5.0)


@pytest.mark.asyncio
async def test_error_history_keeps_last_ten_with_metadata() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(
        tenant, JobCreate(type="fail", payload={"message": "boom"}, max_attempts=10)
    )
    job_id = str(doc["_id"])
    for i in range(10):
        await _wait_claimable(job_id)
        job = await claiming_service.claim_next_job(f"err-{i}")
        assert job is not None
        assert str(job["_id"]) == job_id
        await claiming_service.complete_failure(
            job_id, int(job["fencing_token"]), f"err-{i}", f"boom-{i}"
        )

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "dead"
    assert len(stored["errors"]) == 10
    for entry in stored["errors"]:
        assert "at" in entry
        assert "worker_id" in entry
        assert "attempt" in entry
        assert "message" in entry


@pytest.mark.asyncio
async def test_concurrent_replay_does_not_duplicate_work(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    for round_i in range(20):
        await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
        await db.tenants.update_one(
            {"_id": "tenant-alpha"},
            {"$set": {"has_ready_now": False, "virtual_time": 0.0, "ready_seq": 0}},
        )
        doc = await jobs_service.create_job(
            tenant,
            JobCreate(type="fail", payload={"message": "x"}, max_attempts=1),
        )
        job_id = str(doc["_id"])
        job = await claiming_service.claim_next_job("kill")
        assert job is not None
        await claiming_service.complete_failure(
            job_id, int(job["fencing_token"]), "kill", "x", permanent=True
        )
        token_before = int((await db.jobs.find_one({"_id": job_id}))["fencing_token"])

        async def replay_once(jid: str = job_id) -> int:
            r = await client.post(
                f"/dlq/{jid}/replay",
                headers=auth(None, keys["tenant-alpha"]),
            )
            return r.status_code

        statuses = await asyncio.gather(*[replay_once() for _ in range(20)])
        assert all(s == 200 for s in statuses)

        stored = await db.jobs.find_one({"_id": job_id})
        assert stored is not None
        assert stored["status"] == "pending"
        assert stored["attempt_count"] == 0
        assert stored["fencing_token"] == token_before
        assert stored.get("replayed_at") is not None

        claimed = await claiming_service.claim_next_job(f"after-{round_i}")
        assert claimed is not None
        assert str(claimed["_id"]) == job_id
        assert int(claimed["fencing_token"]) > token_before
        second = await claiming_service.claim_next_job(f"dup-{round_i}")
        assert second is None or str(second["_id"]) != job_id
