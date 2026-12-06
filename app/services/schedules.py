"""Cron schedules with transactional single-fire ticks."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from croniter import CroniterError, croniter
from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import DuplicateKeyError, OperationFailure

from app.db import ensure_aware, get_client, get_db, get_db_now
from app.errors import AppError
from app.models import JobCreate, ScheduleCreate, ScheduleOut
from app.services import audit as audit_service
from app.services import fairness as fairness_service
from app.services.jobs import build_job_doc


def _ensure_aware(dt: datetime) -> datetime:
    return ensure_aware(dt)


def validate_cron(expr: str) -> None:
    parts = expr.split()
    if len(parts) != 5:
        raise AppError(422, "invalid_cron", "Cron expression must have exactly 5 fields")
    try:
        itr = croniter(expr, datetime.now(UTC))
        itr.get_next(datetime)
    except (CroniterError, ValueError, KeyError, TypeError) as exc:
        raise AppError(422, "invalid_cron", f"Invalid cron expression: {exc}") from exc


def next_cron_time(expr: str, after: datetime) -> datetime:
    base = _ensure_aware(after)
    itr = croniter(expr, base)
    nxt = itr.get_next(datetime)
    return _ensure_aware(nxt)


def prev_cron_time(expr: str, before: datetime) -> datetime:
    base = _ensure_aware(before)
    itr = croniter(expr, base)
    prev = itr.get_prev(datetime)
    return _ensure_aware(prev)


def schedule_to_out(doc: dict[str, Any]) -> ScheduleOut:
    return ScheduleOut(
        id=str(doc["_id"]),
        tenant_id=str(doc["tenant_id"]),
        cron=doc["cron"],
        job_template=doc["job_template"],
        enabled=bool(doc.get("enabled", True)),
        next_run_at=_ensure_aware(doc["next_run_at"]),
        last_tick_at=_ensure_aware(doc["last_tick_at"]) if doc.get("last_tick_at") else None,
        created_at=_ensure_aware(doc["created_at"]),
        updated_at=_ensure_aware(doc["updated_at"]),
    )


async def create_schedule(
    tenant: dict[str, Any],
    body: ScheduleCreate,
    *,
    db: AsyncDatabase | None = None,
) -> dict[str, Any]:
    database = db if db is not None else get_db()
    validate_cron(body.cron)
    now = await get_db_now(database)
    doc = {
        "_id": str(uuid4()),
        "tenant_id": str(tenant["_id"]),
        "cron": body.cron,
        "job_template": body.job_template.model_dump(),
        "enabled": body.enabled,
        "next_run_at": next_cron_time(body.cron, now),
        "last_tick_at": None,
        "created_at": now,
        "updated_at": now,
    }
    await database.schedules.insert_one(doc)
    return doc


async def list_schedules(
    tenant_id: str,
    *,
    db: AsyncDatabase | None = None,
) -> list[dict[str, Any]]:
    database = db if db is not None else get_db()
    return (
        await database.schedules.find({"tenant_id": tenant_id})
        .sort([("created_at", -1)])
        .to_list(1000)
    )


async def delete_schedule(
    tenant_id: str,
    schedule_id: str,
    *,
    db: AsyncDatabase | None = None,
) -> None:
    database = db if db is not None else get_db()
    result = await database.schedules.delete_one({"_id": schedule_id, "tenant_id": tenant_id})
    if result.deleted_count == 0:
        raise AppError(404, "not_found", "Schedule not found")


async def process_due_schedules(
    worker_id: str,
    *,
    db: AsyncDatabase | None = None,
    limit: int = 20,
) -> int:
    """
    Claim due schedules and create exactly one job per due tick.
    Missed ticks: create at most one catch-up job (the most recent missed tick).
    """
    database = db if db is not None else get_db()
    now = await get_db_now(database)
    created = 0

    due = (
        await database.schedules.find({"enabled": True, "next_run_at": {"$lte": now}})
        .sort([("next_run_at", 1)])
        .limit(limit)
        .to_list(limit)
    )

    for schedule in due:
        created += await _fire_schedule(database, schedule, worker_id=worker_id, now=now)
    return created


async def _fire_schedule(
    db: AsyncDatabase[Any],
    schedule: dict[str, Any],
    *,
    worker_id: str,
    now: datetime,
) -> int:
    schedule_id = str(schedule["_id"])
    cron = schedule["cron"]

    # Catch-up: use the most recent tick that is <= now, not every missed tick.
    tick_at = prev_cron_time(cron, now + timedelta(microseconds=1))
    if tick_at > now:
        tick_at = prev_cron_time(cron, now)

    next_at = next_cron_time(cron, now)
    template = schedule["job_template"]
    body = JobCreate(
        type=template["type"],
        payload=template.get("payload") or {},
        priority=int(template.get("priority", 5)),
        max_attempts=int(template.get("max_attempts", 3)),
        timeout_seconds=int(template.get("timeout_seconds", 300)),
        cost=int(template.get("cost", 1)),
    )
    job_doc = await build_job_doc(
        db,
        tenant_id=str(schedule["tenant_id"]),
        body=body,
        schedule_id=schedule_id,
        scheduled_tick_at=tick_at,
        now=now,
    )

    client = get_client()
    try:
        async with client.start_session() as session, await session.start_transaction():
            claimed = await db.schedules.find_one_and_update(
                {
                    "_id": schedule_id,
                    "enabled": True,
                    "next_run_at": schedule["next_run_at"],
                },
                {
                    "$set": {
                        "next_run_at": next_at,
                        "last_tick_at": tick_at,
                        "updated_at": now,
                        "last_claimed_by": worker_id,
                    }
                },
                return_document=ReturnDocument.AFTER,
                session=session,
            )
            if claimed is None:
                return 0
            await db.jobs.insert_one(job_doc, session=session)
    except DuplicateKeyError:
        return 0
    except OperationFailure as exc:
        if exc.has_error_label("TransientTransactionError") or exc.code == 112:
            return 0
        raise

    await fairness_service.on_job_enqueued(db, str(schedule["tenant_id"]), job_doc, now=now)
    await audit_service.record(
        db,
        tenant_id=str(schedule["tenant_id"]),
        action="schedule_fired",
        job_id=str(job_doc["_id"]),
        details={"schedule_id": schedule_id, "tick_at": tick_at.isoformat()},
    )
    return 1
