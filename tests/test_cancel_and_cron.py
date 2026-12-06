"""Cancel semantics and cron single-fire / catch-up."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from httpx import AsyncClient

from app.db import get_db, get_db_now
from app.models import JobCreate, ScheduleCreate, ScheduleJobTemplate
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service
from app.services import schedules as schedules_service
from tests.helpers import auth


@pytest.mark.asyncio
async def test_cancel_pending_and_finished_conflict(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    created = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    job_id = created.json()["id"]
    r = await client.post(f"/jobs/{job_id}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 200
    assert r.json()["status"] == "canceled"

    # Create and succeed then cancel -> 409
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(tenant, JobCreate(type="echo", payload={}))
    job = await claiming_service.claim_next_job("c1")
    assert job is not None
    await claiming_service.complete_success(
        str(job["_id"]), int(job["fencing_token"]), "c1", {"ok": True}
    )
    r2 = await client.post(
        f"/jobs/{doc['_id']}/cancel",
        headers=auth(None, keys["tenant-alpha"]),
    )
    assert r2.status_code == 409


@pytest.mark.asyncio
async def test_cancel_running_blocks_worker_writes(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 30}, max_attempts=3)
    )
    job = await claiming_service.claim_next_job("runner")
    assert job is not None
    token = int(job["fencing_token"])
    job_id = str(job["_id"])

    r = await client.post(f"/jobs/{job_id}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 200
    assert r.json()["cancel_requested"] is True

    with pytest.raises(claiming_service.LeaseLostError):
        await claiming_service.complete_success(job_id, token, "runner", {"no": True})

    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    assert stored["status"] == "canceled"


@pytest.mark.asyncio
async def test_cron_exactly_one_job_per_tick_with_3_workers() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)

    # Every minute cron, force next_run_at into the past
    sched = await schedules_service.create_schedule(
        tenant,
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(type="echo", payload={"cron": True}),
            enabled=True,
        ),
    )
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(seconds=5)}},
    )
    sched = await db.schedules.find_one({"_id": sched["_id"]})
    assert sched is not None

    results = await asyncio.gather(
        schedules_service.process_due_schedules("w1"),
        schedules_service.process_due_schedules("w2"),
        schedules_service.process_due_schedules("w3"),
    )
    assert sum(results) == 1
    count = await db.jobs.count_documents({"schedule_id": str(sched["_id"])})
    assert count == 1


@pytest.mark.asyncio
async def test_cron_missed_ticks_create_at_most_one_catchup() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)

    sched = await schedules_service.create_schedule(
        tenant,
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(type="echo", payload={"catchup": True}),
        ),
    )
    # Simulate long downtime: next_run_at far in the past
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(minutes=30)}},
    )
    created = await schedules_service.process_due_schedules("catchup-w")
    assert created == 1
    count = await db.jobs.count_documents({"schedule_id": str(sched["_id"])})
    assert count == 1
