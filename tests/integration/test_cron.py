"""Integration: cron single-fire, catch-up, disabled, invalid, delete race."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from app.db import get_db, get_db_now
from app.errors import AppError
from app.models import ScheduleCreate, ScheduleJobTemplate
from app.services import schedules as schedules_service


@pytest.mark.asyncio
async def test_three_workers_create_exactly_one_job_per_tick() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    sched = await schedules_service.create_schedule(
        tenant,
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(type="echo", payload={"cron": True}),
        ),
    )
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(seconds=5)}},
    )
    results = await asyncio.gather(
        *[schedules_service.process_due_schedules(f"w{i}") for i in range(3)]
    )
    assert sum(results) == 1
    assert await db.jobs.count_documents({"schedule_id": str(sched["_id"])}) == 1


@pytest.mark.asyncio
async def test_missed_ticks_create_at_most_one_catchup() -> None:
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
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(minutes=45)}},
    )
    created = await schedules_service.process_due_schedules("catchup")
    assert created == 1
    assert await db.jobs.count_documents({"schedule_id": str(sched["_id"])}) == 1


@pytest.mark.asyncio
async def test_disabled_schedule_does_not_fire() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    sched = await schedules_service.create_schedule(
        tenant,
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(type="echo", payload={}),
            enabled=False,
        ),
    )
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(seconds=5)}},
    )
    assert await schedules_service.process_due_schedules("off") == 0
    assert await db.jobs.count_documents({"schedule_id": str(sched["_id"])}) == 0


@pytest.mark.asyncio
async def test_invalid_cron_rejected() -> None:
    tenant = await get_db().tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    with pytest.raises(AppError) as exc:
        await schedules_service.create_schedule(
            tenant,
            ScheduleCreate(
                cron="0 0 31 2 *",
                job_template=ScheduleJobTemplate(type="echo", payload={}),
            ),
        )
    assert exc.value.status_code == 422


@pytest.mark.asyncio
async def test_delete_during_processing_is_safe() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    now = await get_db_now(db)
    sched = await schedules_service.create_schedule(
        tenant,
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(type="echo", payload={}),
        ),
    )
    await db.schedules.update_one(
        {"_id": sched["_id"]},
        {"$set": {"next_run_at": now - timedelta(seconds=2)}},
    )
    await schedules_service.delete_schedule("tenant-alpha", str(sched["_id"]))
    created = await schedules_service.process_due_schedules("after-delete")
    assert created == 0
