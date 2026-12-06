"""Job document helpers: create, serialize, list, cancel, fairness flags."""

from __future__ import annotations

import base64
import json
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import DuplicateKeyError

from app.db import ensure_aware, get_db, get_db_now
from app.errors import AppError
from app.models import JobCreate, JobOut, JobStatus
from app.services import audit as audit_service
from app.services import fairness as fairness_service


def _ensure_aware(dt: datetime) -> datetime:
    return ensure_aware(dt)


def encode_cursor(created_at: datetime, job_id: str) -> str:
    raw = json.dumps({"c": _ensure_aware(created_at).isoformat(), "i": job_id})
    return base64.urlsafe_b64encode(raw.encode("utf-8")).decode("ascii")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = json.loads(base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8"))
    except Exception as exc:
        raise AppError(422, "invalid_cursor", "Invalid pagination cursor") from exc
    if not isinstance(raw, dict):
        raise AppError(422, "invalid_cursor", "Invalid pagination cursor")
    c_val = raw.get("c")
    i_val = raw.get("i")
    if not isinstance(c_val, str) or not isinstance(i_val, str) or not i_val:
        raise AppError(422, "invalid_cursor", "Invalid pagination cursor")
    try:
        return _ensure_aware(datetime.fromisoformat(c_val)), i_val
    except ValueError as exc:
        raise AppError(422, "invalid_cursor", "Invalid pagination cursor") from exc


def job_to_out(doc: dict[str, Any], *, children: list[str] | None = None) -> JobOut:
    return JobOut(
        id=str(doc["_id"]),
        tenant_id=str(doc["tenant_id"]),
        type=doc["type"],
        payload=doc.get("payload") or {},
        priority=int(doc.get("priority", 0)),
        cost=int(doc.get("cost", 1)),
        status=JobStatus(doc["status"]),
        run_at=_ensure_aware(doc["run_at"]),
        attempt_count=int(doc.get("attempt_count", 0)),
        max_attempts=int(doc.get("max_attempts", 3)),
        timeout_seconds=int(doc.get("timeout_seconds", 300)),
        fencing_token=int(doc.get("fencing_token", 0)),
        result=doc.get("result"),
        last_error=doc.get("last_error"),
        errors=doc.get("errors") or [],
        depends_on=[str(x) for x in (doc.get("depends_on") or [])],
        pending_parent_ids=[str(x) for x in (doc.get("pending_parent_ids") or [])],
        on_parent_failure=doc.get("on_parent_failure", "cancel"),
        canceled_by_parent_id=(
            str(doc["canceled_by_parent_id"]) if doc.get("canceled_by_parent_id") else None
        ),
        cancel_requested=bool(doc.get("cancel_requested", False)),
        lease_owner=doc.get("lease_owner"),
        lease_expires_at=(
            _ensure_aware(doc["lease_expires_at"]) if doc.get("lease_expires_at") else None
        ),
        created_at=_ensure_aware(doc["created_at"]),
        updated_at=_ensure_aware(doc["updated_at"]),
        claimed_at=_ensure_aware(doc["claimed_at"]) if doc.get("claimed_at") else None,
        finished_at=_ensure_aware(doc["finished_at"]) if doc.get("finished_at") else None,
        parents=[str(x) for x in (doc.get("depends_on") or [])],
        children=children if children is not None else [],
    )


async def resolve_run_at(
    db: AsyncDatabase[Any],
    *,
    run_at: datetime | None,
    delay_seconds: float | None,
    now: datetime | None = None,
) -> datetime:
    current_now = now or await get_db_now(db)
    if run_at is not None:
        return _ensure_aware(run_at)
    if delay_seconds is not None:
        return current_now + timedelta(seconds=delay_seconds)
    return current_now


async def build_job_doc(
    db: AsyncDatabase[Any],
    *,
    tenant_id: str,
    body: JobCreate,
    parent_ids: list[str] | None = None,
    pending_parent_ids: list[str] | None = None,
    canceled_by_parent_id: str | None = None,
    job_id: str | None = None,
    idempotency_key: str | None = None,
    schedule_id: str | None = None,
    scheduled_tick_at: datetime | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    current_now = now or await get_db_now(db)
    run_at = await resolve_run_at(
        db,
        run_at=body.run_at,
        delay_seconds=body.delay_seconds,
        now=current_now,
    )
    parents = list(dict.fromkeys(parent_ids if parent_ids is not None else body.depends_on))
    pending = (
        list(dict.fromkeys(pending_parent_ids)) if pending_parent_ids is not None else list(parents)
    )
    if canceled_by_parent_id is not None:
        status = JobStatus.canceled.value
        is_claimable = False
        claimable_at: datetime | None = None
        finished_at: datetime | None = current_now
    elif pending:
        status = JobStatus.blocked.value
        is_claimable = False
        claimable_at = None
        finished_at = None
    else:
        status = JobStatus.pending.value
        is_claimable = True
        claimable_at = run_at
        finished_at = None

    return {
        "_id": job_id or str(uuid4()),
        "tenant_id": tenant_id,
        "type": body.type,
        "payload": body.payload,
        "priority": body.priority,
        "cost": body.cost,
        "status": status,
        "run_at": run_at,
        "is_claimable": is_claimable,
        "claimable_at": claimable_at,
        "attempt_count": 0,
        "max_attempts": body.max_attempts,
        "timeout_seconds": body.timeout_seconds,
        "fencing_token": 0,  # nosec B105
        "lease_owner": None,
        "lease_expires_at": None,
        "cancel_requested": False,
        "depends_on": parents,
        "pending_parent_ids": pending,
        "on_parent_failure": body.on_parent_failure,
        "canceled_by_parent_id": canceled_by_parent_id,
        "result": None,
        "last_error": None,
        "errors": [],
        "idempotency_key": idempotency_key or None,
        "schedule_id": schedule_id,
        "scheduled_tick_at": scheduled_tick_at,
        "created_at": current_now,
        "updated_at": current_now,
        "claimed_at": None,
        "finished_at": finished_at,
    }


async def validate_parents(
    db: AsyncDatabase[Any],
    tenant_id: str,
    parent_ids: list[str],
    *,
    session: AsyncClientSession | None = None,
) -> dict[str, str]:
    if not parent_ids:
        return {}
    unique = list(dict.fromkeys(parent_ids))
    cursor = db.jobs.find(
        {"_id": {"$in": unique}, "tenant_id": tenant_id},
        projection={"_id": 1, "status": 1},
        session=session,
    )
    statuses = {str(doc["_id"]): str(doc["status"]) async for doc in cursor}
    missing = [pid for pid in unique if pid not in statuses]
    if missing:
        raise AppError(422, "invalid_parents", f"Unknown parent job ids: {missing}")
    return statuses


async def find_by_idempotency_key(
    tenant_id: str,
    idempotency_key: str,
    *,
    db: AsyncDatabase[Any] | None = None,
) -> dict[str, Any] | None:
    """Return an existing job for (tenant, idempotency_key), or None."""
    database = db if db is not None else get_db()
    return await database.jobs.find_one(
        {"tenant_id": tenant_id, "idempotency_key": idempotency_key}
    )


async def create_job(
    tenant: dict[str, Any],
    body: JobCreate,
    *,
    idempotency_key: str | None = None,
    db: AsyncDatabase[Any] | None = None,
) -> dict[str, Any]:
    from app.services import dag as dag_service

    database = db if db is not None else get_db()
    tenant_id = str(tenant["_id"])
    clean_key = idempotency_key.strip() if idempotency_key else None
    clean_key = clean_key or None

    if clean_key:
        existing = await find_by_idempotency_key(tenant_id, clean_key, db=database)
        if existing is not None:
            return existing

    parent_statuses = await validate_parents(database, tenant_id, body.depends_on)
    pending_parents: list[str] = []
    canceled_by: str | None = None
    for pid in dict.fromkeys(body.depends_on):
        p_status = parent_statuses[pid]
        if p_status == JobStatus.succeeded.value:
            continue
        if p_status in (JobStatus.dead.value, JobStatus.canceled.value):
            if body.on_parent_failure == "continue":
                continue
            if body.on_parent_failure == "cancel":
                canceled_by = pid
                break
        pending_parents.append(pid)

    now = await get_db_now(database)
    doc = await build_job_doc(
        database,
        tenant_id=tenant_id,
        body=body,
        pending_parent_ids=pending_parents,
        canceled_by_parent_id=canceled_by,
        idempotency_key=clean_key,
        now=now,
    )
    try:
        await database.jobs.insert_one(doc)
    except DuplicateKeyError:
        if clean_key:
            existing = await database.jobs.find_one(
                {"tenant_id": tenant_id, "idempotency_key": clean_key}
            )
            if existing is not None:
                return existing
        raise

    # Reconcile if any pending parent transitioned to terminal state during insert.
    if doc["status"] == JobStatus.blocked.value and doc["pending_parent_ids"]:
        refreshed_parents = await validate_parents(
            database, tenant_id, list(doc["pending_parent_ids"])
        )
        for pid, p_status in refreshed_parents.items():
            if p_status == JobStatus.succeeded.value:
                await dag_service.release_parent_by_id(database, doc, pid, now)
            elif p_status in (JobStatus.dead.value, JobStatus.canceled.value):
                if body.on_parent_failure == "continue":
                    await dag_service.release_parent_by_id(database, doc, pid, now)
                elif body.on_parent_failure == "cancel":
                    await dag_service.cascade_from_parent(
                        database,
                        tenant_id=tenant_id,
                        parent_id=pid,
                        parent_outcome="failed" if p_status == JobStatus.dead.value else "canceled",
                    )
                    break
        latest = await database.jobs.find_one({"_id": doc["_id"], "tenant_id": tenant_id})
        if latest is not None:
            doc = latest

    await fairness_service.on_job_enqueued(database, tenant_id, doc, now=now)
    await audit_service.record(
        database,
        tenant_id=tenant_id,
        action="job_created",
        job_id=str(doc["_id"]),
        details={"type": doc["type"], "status": doc["status"]},
    )
    return doc


async def get_job_for_tenant(
    tenant_id: str,
    job_id: str,
    *,
    db: AsyncDatabase | None = None,
) -> dict[str, Any]:
    database = db if db is not None else get_db()
    doc = await database.jobs.find_one({"_id": job_id, "tenant_id": tenant_id})
    if doc is None:
        raise AppError(404, "not_found", "Job not found")
    return doc


async def get_children_ids(
    tenant_id: str,
    job_id: str,
    *,
    db: AsyncDatabase | None = None,
) -> list[str]:
    database = db if db is not None else get_db()
    cursor = database.jobs.find(
        {"tenant_id": tenant_id, "depends_on": job_id},
        projection={"_id": 1},
    )
    return [str(doc["_id"]) async for doc in cursor]


async def list_jobs(
    tenant_id: str,
    *,
    status: str | None = None,
    type_: str | None = None,
    cursor: str | None = None,
    limit: int = 50,
    db: AsyncDatabase | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    database = db if db is not None else get_db()
    limit = max(1, min(limit, 200))
    query: dict[str, Any] = {"tenant_id": tenant_id}
    if status:
        query["status"] = status
    if type_:
        query["type"] = type_
    if cursor:
        created_at, job_id = decode_cursor(cursor)
        query["$or"] = [
            {"created_at": {"$lt": created_at}},
            {"created_at": created_at, "_id": {"$lt": job_id}},
        ]
    docs = (
        await database.jobs.find(query)
        .sort([("created_at", -1), ("_id", -1)])
        .limit(limit + 1)
        .to_list(limit + 1)
    )
    next_cursor = None
    if len(docs) > limit:
        last = docs[limit - 1]
        next_cursor = encode_cursor(last["created_at"], str(last["_id"]))
        docs = docs[:limit]
    return docs, next_cursor


async def cancel_job(
    tenant: dict[str, Any],
    job_id: str,
    *,
    db: AsyncDatabase | None = None,
) -> dict[str, Any]:
    from app.services import dag as dag_service

    database = db if db is not None else get_db()
    tenant_id = str(tenant["_id"])
    doc = await get_job_for_tenant(tenant_id, job_id, db=database)
    status = doc["status"]

    if status in (JobStatus.succeeded.value, JobStatus.dead.value, JobStatus.canceled.value):
        raise AppError(409, "conflict", f"Cannot cancel job in status {status}")

    now = await get_db_now(database)
    if status in (JobStatus.pending.value, JobStatus.blocked.value):
        updated = await database.jobs.find_one_and_update(
            {
                "_id": job_id,
                "tenant_id": tenant_id,
                "status": {"$in": [JobStatus.pending.value, JobStatus.blocked.value]},
            },
            {
                "$set": {
                    "status": JobStatus.canceled.value,
                    "is_claimable": False,
                    "claimable_at": None,
                    "updated_at": now,
                    "finished_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is None:
            # raced into another terminal/running state
            doc = await get_job_for_tenant(tenant_id, job_id, db=database)
            if doc["status"] == JobStatus.running.value:
                return await _request_cancel_running(database, tenant_id, job_id, now)
            raise AppError(409, "conflict", f"Cannot cancel job in status {doc['status']}")
        await fairness_service.refresh_tenant_ready_flags(database, tenant_id)
        await dag_service.cascade_from_parent(
            database,
            tenant_id=tenant_id,
            parent_id=job_id,
            parent_outcome="canceled",
        )
        await audit_service.record(
            database,
            tenant_id=tenant_id,
            action="job_canceled",
            job_id=job_id,
            details={"mode": "immediate"},
        )
        return updated

    if status == JobStatus.running.value:
        return await _request_cancel_running(database, tenant_id, job_id, now)

    raise AppError(409, "conflict", f"Cannot cancel job in status {status}")


async def _request_cancel_running(
    db: AsyncDatabase[Any],
    tenant_id: str,
    job_id: str,
    now: datetime,
) -> dict[str, Any]:
    updated = await db.jobs.find_one_and_update(
        {
            "_id": job_id,
            "tenant_id": tenant_id,
            "status": JobStatus.running.value,
        },
        {
            "$set": {
                "cancel_requested": True,
                "is_claimable": False,
                "claimable_at": None,
                "updated_at": now,
            }
        },
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        doc = await get_job_for_tenant(tenant_id, job_id, db=db)
        raise AppError(409, "conflict", f"Cannot cancel job in status {doc['status']}")
    await fairness_service.refresh_tenant_ready_flags(db, tenant_id)
    await audit_service.record(
        db,
        tenant_id=tenant_id,
        action="job_cancel_requested",
        job_id=job_id,
        details={},
    )
    return dict(updated)


async def get_stats(tenant_id: str, *, db: AsyncDatabase[Any] | None = None) -> dict[str, int]:
    database = db if db is not None else get_db()
    pipeline: list[dict[str, Any]] = [
        {"$match": {"tenant_id": tenant_id}},
        {"$group": {"_id": "$status", "count": {"$sum": 1}}},
    ]
    counts = {s.value: 0 for s in JobStatus}
    cursor = await database.jobs.aggregate(pipeline)
    async for row in cursor:
        counts[str(row["_id"])] = int(row["count"])
    return counts
