"""Atomic claim, fencing, heartbeats, retries, and DLQ."""

from __future__ import annotations

import logging
import random
from datetime import timedelta
from typing import Any

from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase

from app.config import Settings, get_settings
from app.db import get_db, get_db_now
from app.errors import AppError
from app.models import JobStatus
from app.services import audit as audit_service
from app.services import dag as dag_service
from app.services import fairness as fairness_service

logger = logging.getLogger(__name__)
MAX_ERROR_MESSAGE_LEN = 4096


class LeaseLostError(Exception):
    """Worker no longer owns the job (fencing token mismatch or cancel)."""


def compute_backoff_seconds(
    attempt_number: int,
    *,
    base: float,
    cap: float,
    rng: random.Random | None = None,
) -> float:
    """
    Delay before attempt N+1 after failure of attempt N.
    delay = min(cap, base * 2^(N-1)) * uniform(0.5, 1.0)
    attempt_number is the attempt that just failed (1-based after claim).
    """
    n = max(1, attempt_number)
    raw = min(cap, base * (2 ** (n - 1)))
    jitter = (rng or random).uniform(0.5, 1.0)
    return float(raw * jitter)


async def finalize_expired_final_attempts(db: AsyncDatabase[Any]) -> int:
    """Finalize expired running jobs that exhausted attempts or were cancel-requested."""
    now = await get_db_now(db)
    moved = 0

    cancel_cursor = db.jobs.find(
        {
            "status": JobStatus.running.value,
            "cancel_requested": True,
            "lease_expires_at": {"$lte": now},
        },
        projection={"_id": 1, "tenant_id": 1},
        limit=100,
    )
    async for job in cancel_cursor:
        updated = await db.jobs.find_one_and_update(
            {
                "_id": job["_id"],
                "status": JobStatus.running.value,
                "cancel_requested": True,
                "lease_expires_at": {"$lte": now},
            },
            {
                "$set": {
                    "status": JobStatus.canceled.value,
                    "is_claimable": False,
                    "claimable_at": None,
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "updated_at": now,
                    "finished_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            moved += 1
            await fairness_service.refresh_tenant_ready_flags(db, str(updated["tenant_id"]))
            await dag_service.cascade_from_parent(
                db,
                tenant_id=str(updated["tenant_id"]),
                parent_id=str(updated["_id"]),
                parent_outcome="canceled",
            )
            await audit_service.record(
                db,
                tenant_id=str(updated["tenant_id"]),
                action="job_canceled",
                job_id=str(updated["_id"]),
                details={"mode": "lease_expired_cancel"},
            )

    cursor = db.jobs.find(
        {
            "status": JobStatus.running.value,
            "is_claimable": False,
            "cancel_requested": False,
            "lease_expires_at": {"$lte": now},
            "$expr": {"$gte": ["$attempt_count", "$max_attempts"]},
        },
        projection={"_id": 1, "tenant_id": 1, "attempt_count": 1, "lease_owner": 1},
        limit=100,
    )
    async for job in cursor:
        error = {
            "at": now,
            "worker_id": job.get("lease_owner"),
            "attempt": job.get("attempt_count", 0),
            "message": "Lease expired on final attempt",
        }
        updated = await db.jobs.find_one_and_update(
            {
                "_id": job["_id"],
                "status": JobStatus.running.value,
                "is_claimable": False,
                "cancel_requested": False,
                "lease_expires_at": {"$lte": now},
                "$expr": {"$gte": ["$attempt_count", "$max_attempts"]},
            },
            {
                "$set": {
                    "status": JobStatus.dead.value,
                    "last_error": error["message"],
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "updated_at": now,
                    "finished_at": now,
                },
                "$push": {"errors": {"$each": [error], "$slice": -10}},
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is not None:
            moved += 1
            await fairness_service.refresh_tenant_ready_flags(db, str(updated["tenant_id"]))
            await dag_service.cascade_from_parent(
                db,
                tenant_id=str(updated["tenant_id"]),
                parent_id=str(updated["_id"]),
                parent_outcome="failed",
            )
            await audit_service.record(
                db,
                tenant_id=str(updated["tenant_id"]),
                action="job_dead",
                job_id=str(updated["_id"]),
                details={"reason": "lease_expired_final"},
            )
    return moved


async def claim_next_job(
    worker_id: str,
    *,
    db: AsyncDatabase[Any] | None = None,
    settings: Settings | None = None,
    max_tenant_retries: int = 8,
) -> dict[str, Any] | None:
    """Select a fair tenant and atomically claim one job with fencing token."""
    database = db if db is not None else get_db()
    settings = settings or get_settings()
    await finalize_expired_final_attempts(database)

    for _ in range(max_tenant_retries):
        tenant = await fairness_service.select_tenant_for_claim(database)
        if tenant is None:
            return None

        job = await _claim_for_tenant(
            database,
            tenant_id=str(tenant["_id"]),
            worker_id=worker_id,
            lease_seconds=settings.lease_seconds,
        )
        if job is None:
            await fairness_service.refund_tenant_selection(database, tenant)
            continue

        cost = float(job.get("cost", 1))
        await fairness_service.adjust_tenant_cost(database, tenant, actual_cost=cost)
        errors = job.get("errors") or []
        if (
            int(job.get("attempt_count", 0)) > 1
            and errors
            and errors[-1].get("message") == "Lease expired"
            and errors[-1].get("at") == job.get("claimed_at")
        ):
            await audit_service.record(
                database,
                tenant_id=str(job["tenant_id"]),
                action="lease_expired",
                job_id=str(job["_id"]),
                details={
                    "previous_worker_id": errors[-1].get("worker_id"),
                    "attempt": errors[-1].get("attempt"),
                },
            )
        await audit_service.record(
            database,
            tenant_id=str(job["tenant_id"]),
            action="job_claimed",
            job_id=str(job["_id"]),
            details={
                "worker_id": worker_id,
                "fencing_token": job["fencing_token"],
                "attempt_count": job["attempt_count"],
            },
        )
        return job
    return None


def _claim_pipeline(worker_id: str, lease_ms: int) -> list[dict[str, Any]]:
    new_exp = {"$dateAdd": {"startDate": "$$NOW", "unit": "millisecond", "amount": lease_ms}}
    next_attempt = {"$add": ["$attempt_count", 1]}
    can_reclaim_again = {"$lt": [next_attempt, "$max_attempts"]}
    return [
        {
            "$set": {
                "errors": {
                    "$cond": [
                        {"$eq": ["$status", "running"]},
                        {
                            "$slice": [
                                {
                                    "$concatArrays": [
                                        {"$ifNull": ["$errors", []]},
                                        [
                                            {
                                                "at": "$$NOW",
                                                "worker_id": "$lease_owner",
                                                "attempt": "$attempt_count",
                                                "message": "Lease expired",
                                            }
                                        ],
                                    ]
                                },
                                -10,
                            ]
                        },
                        {"$ifNull": ["$errors", []]},
                    ]
                },
                "status": "running",
                "attempt_count": next_attempt,
                "fencing_token": {"$add": ["$fencing_token", 1]},
                "lease_owner": worker_id,
                "lease_expires_at": new_exp,
                "is_claimable": can_reclaim_again,
                "claimable_at": {"$cond": [can_reclaim_again, new_exp, None]},
                "cancel_requested": False,
                "claimed_at": "$$NOW",
                "updated_at": "$$NOW",
            }
        }
    ]


async def _claim_for_tenant(
    db: AsyncDatabase[Any],
    *,
    tenant_id: str,
    worker_id: str,
    lease_seconds: float,
) -> dict[str, Any] | None:
    now = await get_db_now(db)
    lease_ms = max(1, int(lease_seconds * 1000))
    claim_filter = {
        "tenant_id": tenant_id,
        "is_claimable": True,
        "cancel_requested": False,
        "claimable_at": {"$lte": now},
        "$expr": {"$lte": ["$claimable_at", "$$NOW"]},
    }
    return await db.jobs.find_one_and_update(
        claim_filter,
        _claim_pipeline(worker_id, lease_ms),
        sort=[("priority", -1), ("claimable_at", 1), ("created_at", 1)],
        return_document=ReturnDocument.AFTER,
    )


async def claim_job_by_id(
    job_id: str,
    worker_id: str,
    *,
    db: AsyncDatabase[Any] | None = None,
    settings: Settings | None = None,
) -> dict[str, Any] | None:
    """Atomically claim one specific job by id (for tests and targeted recovery)."""
    database = db if db is not None else get_db()
    settings = settings or get_settings()
    now = await get_db_now(database)
    lease_ms = max(1, int(settings.lease_seconds * 1000))
    return await database.jobs.find_one_and_update(
        {
            "_id": job_id,
            "is_claimable": True,
            "cancel_requested": False,
            "claimable_at": {"$lte": now},
            "$expr": {"$lte": ["$claimable_at", "$$NOW"]},
        },
        _claim_pipeline(worker_id, lease_ms),
        return_document=ReturnDocument.AFTER,
    )


async def heartbeat(
    job_id: str,
    fencing_token: int,
    worker_id: str,
    *,
    db: AsyncDatabase[Any] | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    database = db if db is not None else get_db()
    settings = settings or get_settings()
    lease_ms = max(1, int(settings.lease_seconds * 1000))
    new_exp = {"$dateAdd": {"startDate": "$$NOW", "unit": "millisecond", "amount": lease_ms}}
    can_reclaim = {"$lt": ["$attempt_count", "$max_attempts"]}

    updated = await database.jobs.find_one_and_update(
        {
            "_id": job_id,
            "status": JobStatus.running.value,
            "fencing_token": fencing_token,
            "cancel_requested": False,
            "lease_owner": worker_id,
        },
        [
            {
                "$set": {
                    "lease_expires_at": new_exp,
                    "is_claimable": can_reclaim,
                    "claimable_at": {"$cond": [can_reclaim, new_exp, None]},
                    "updated_at": "$$NOW",
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        await _maybe_finalize_cancel(database, job_id, fencing_token)
        raise LeaseLostError(f"Heartbeat rejected for job {job_id} token {fencing_token}")
    return updated


async def complete_success(
    job_id: str,
    fencing_token: int,
    worker_id: str,
    result: Any,
    *,
    db: AsyncDatabase[Any] | None = None,
) -> dict[str, Any]:
    database = db if db is not None else get_db()
    now = await get_db_now(database)
    updated = await database.jobs.find_one_and_update(
        {
            "_id": job_id,
            "status": JobStatus.running.value,
            "fencing_token": fencing_token,
            "cancel_requested": False,
            "lease_owner": worker_id,
        },
        {
            "$set": {
                "status": JobStatus.succeeded.value,
                "result": result,
                "last_error": None,
                "is_claimable": False,
                "claimable_at": None,
                "lease_owner": None,
                "lease_expires_at": None,
                "updated_at": now,
                "finished_at": now,
            }
        },
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        await _maybe_finalize_cancel(database, job_id, fencing_token)
        raise LeaseLostError(f"Success write rejected for job {job_id}")

    await fairness_service.refresh_tenant_ready_flags(database, str(updated["tenant_id"]))
    await dag_service.on_parent_succeeded(database, updated)
    await audit_service.record(
        database,
        tenant_id=str(updated["tenant_id"]),
        action="job_succeeded",
        job_id=job_id,
        details={"fencing_token": fencing_token},
    )
    return updated


async def complete_failure(
    job_id: str,
    fencing_token: int,
    worker_id: str,
    message: str,
    *,
    permanent: bool = False,
    db: AsyncDatabase[Any] | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    database = db if db is not None else get_db()
    settings = settings or get_settings()
    now = await get_db_now(database)
    truncated_msg = message[:MAX_ERROR_MESSAGE_LEN]

    current = await database.jobs.find_one(
        {
            "_id": job_id,
            "status": JobStatus.running.value,
            "fencing_token": fencing_token,
            "cancel_requested": False,
            "lease_owner": worker_id,
        }
    )
    if current is None:
        await _maybe_finalize_cancel(database, job_id, fencing_token)
        raise LeaseLostError(f"Failure write rejected for job {job_id}")

    attempt = int(current.get("attempt_count", 1))
    max_attempts = int(current.get("max_attempts", 3))
    error = {
        "at": now,
        "worker_id": worker_id,
        "attempt": attempt,
        "message": truncated_msg,
    }

    go_dead = permanent or attempt >= max_attempts
    if go_dead:
        updated = await database.jobs.find_one_and_update(
            {
                "_id": job_id,
                "status": JobStatus.running.value,
                "fencing_token": fencing_token,
                "cancel_requested": False,
                "lease_owner": worker_id,
            },
            {
                "$set": {
                    "status": JobStatus.dead.value,
                    "last_error": truncated_msg,
                    "is_claimable": False,
                    "claimable_at": None,
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "updated_at": now,
                    "finished_at": now,
                },
                "$push": {"errors": {"$each": [error], "$slice": -10}},
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is None:
            await _maybe_finalize_cancel(database, job_id, fencing_token)
            raise LeaseLostError(f"Failure write rejected for job {job_id}")
        await fairness_service.refresh_tenant_ready_flags(database, str(updated["tenant_id"]))
        await dag_service.cascade_from_parent(
            database,
            tenant_id=str(updated["tenant_id"]),
            parent_id=job_id,
            parent_outcome="failed",
        )
        await audit_service.record(
            database,
            tenant_id=str(updated["tenant_id"]),
            action="job_dead",
            job_id=job_id,
            details={"message": truncated_msg, "permanent": permanent},
        )
        return updated

    delay = compute_backoff_seconds(
        attempt,
        base=settings.retry_base_seconds,
        cap=settings.retry_cap_seconds,
    )
    run_at = now + timedelta(seconds=delay)
    updated = await database.jobs.find_one_and_update(
        {
            "_id": job_id,
            "status": JobStatus.running.value,
            "fencing_token": fencing_token,
            "cancel_requested": False,
            "lease_owner": worker_id,
        },
        {
            "$set": {
                "status": JobStatus.pending.value,
                "last_error": truncated_msg,
                "run_at": run_at,
                "is_claimable": True,
                "claimable_at": run_at,
                "lease_owner": None,
                "lease_expires_at": None,
                "updated_at": now,
            },
            "$push": {"errors": {"$each": [error], "$slice": -10}},
        },
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        await _maybe_finalize_cancel(database, job_id, fencing_token)
        raise LeaseLostError(f"Failure write rejected for job {job_id}")

    await fairness_service.on_job_enqueued(database, str(updated["tenant_id"]), updated, now=now)
    await audit_service.record(
        database,
        tenant_id=str(updated["tenant_id"]),
        action="job_retry_scheduled",
        job_id=job_id,
        details={"run_at": run_at.isoformat(), "attempt": attempt},
    )
    return updated


async def release_lease_clean(
    job_id: str,
    fencing_token: int,
    worker_id: str,
    *,
    db: AsyncDatabase[Any] | None = None,
) -> None:
    """Return job to pending on forced interruption without burning an attempt."""
    database = db if db is not None else get_db()
    updated = await database.jobs.find_one_and_update(
        {
            "_id": job_id,
            "status": JobStatus.running.value,
            "fencing_token": fencing_token,
            "cancel_requested": False,
            "lease_owner": worker_id,
        },
        [
            {
                "$set": {
                    "status": "pending",
                    "is_claimable": True,
                    "claimable_at": "$$NOW",
                    "run_at": "$$NOW",
                    "lease_owner": None,
                    "lease_expires_at": None,
                    "attempt_count": {"$max": [0, {"$subtract": ["$attempt_count", 1]}]},
                    # Keep fencing token as-is (monotonic); next claim increments again.
                    "updated_at": "$$NOW",
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        await _maybe_finalize_cancel(database, job_id, fencing_token)
        return
    await fairness_service.on_job_enqueued(database, str(updated["tenant_id"]), updated)


async def _maybe_finalize_cancel(
    db: AsyncDatabase[Any],
    job_id: str,
    fencing_token: int,
) -> None:
    now = await get_db_now(db)
    updated = await db.jobs.find_one_and_update(
        {
            "_id": job_id,
            "status": JobStatus.running.value,
            "fencing_token": fencing_token,
            "cancel_requested": True,
        },
        {
            "$set": {
                "status": JobStatus.canceled.value,
                "is_claimable": False,
                "claimable_at": None,
                "lease_owner": None,
                "lease_expires_at": None,
                "updated_at": now,
                "finished_at": now,
            }
        },
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        return
    await fairness_service.refresh_tenant_ready_flags(db, str(updated["tenant_id"]))
    await dag_service.cascade_from_parent(
        db,
        tenant_id=str(updated["tenant_id"]),
        parent_id=job_id,
        parent_outcome="canceled",
    )
    await audit_service.record(
        db,
        tenant_id=str(updated["tenant_id"]),
        action="job_canceled",
        job_id=job_id,
        details={"mode": "running_finalize"},
    )


async def list_dlq(
    tenant_id: str,
    *,
    cursor: str | None = None,
    limit: int = 50,
    db: AsyncDatabase[Any] | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    from app.services.jobs import list_jobs

    return await list_jobs(
        tenant_id,
        status=JobStatus.dead.value,
        cursor=cursor,
        limit=limit,
        db=db,
    )


async def replay_dlq(
    tenant: dict[str, Any],
    job_id: str,
    *,
    db: AsyncDatabase[Any] | None = None,
) -> dict[str, Any]:
    database = db if db is not None else get_db()
    tenant_id = str(tenant["_id"])
    now = await get_db_now(database)

    # Idempotent: if already pending from a prior replay, return it.
    existing = await database.jobs.find_one({"_id": job_id, "tenant_id": tenant_id})
    if existing is None:
        raise AppError(404, "not_found", "Job not found")
    if (
        existing["status"] == JobStatus.pending.value
        and existing.get("attempt_count", 0) == 0
        and existing.get("replayed_at") is not None
    ):
        return existing
    if existing["status"] != JobStatus.dead.value:
        raise AppError(409, "conflict", "Only dead jobs can be replayed")

    updated = await database.jobs.find_one_and_update(
        {
            "_id": job_id,
            "tenant_id": tenant_id,
            "status": JobStatus.dead.value,
        },
        {
            "$set": {
                "status": JobStatus.pending.value,
                "attempt_count": 0,
                "is_claimable": True,
                "claimable_at": now,
                "run_at": now,
                "last_error": None,
                "result": None,
                "lease_owner": None,
                "lease_expires_at": None,
                "cancel_requested": False,
                "replayed_at": now,
                "updated_at": now,
                "finished_at": None,
            }
            # fencing_token kept as-is and continues growing on next claim
        },
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        current = await database.jobs.find_one({"_id": job_id, "tenant_id": tenant_id})
        if (
            current
            and current["status"] == JobStatus.pending.value
            and current.get("attempt_count", 0) == 0
            and current.get("replayed_at") is not None
        ):
            return current
        raise AppError(409, "conflict", "Only dead jobs can be replayed")

    await fairness_service.on_job_enqueued(database, tenant_id, updated, now=now)
    await audit_service.record(
        database,
        tenant_id=tenant_id,
        action="job_replayed",
        job_id=job_id,
        details={},
    )
    return updated
