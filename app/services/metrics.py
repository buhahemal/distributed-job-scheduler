"""Aggregate operational metrics."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from pymongo.asynchronous.database import AsyncDatabase

from app.db import ensure_aware, get_db_now
from app.models import JobStatus


async def collect_metrics(db: AsyncDatabase[Any]) -> dict[str, Any]:
    now = await get_db_now(db)
    window_start = now - timedelta(minutes=5)

    queue_depth: dict[str, int] = {}
    pipeline: list[dict[str, Any]] = [
        {
            "$match": {
                "status": {"$in": [JobStatus.pending.value, JobStatus.blocked.value]},
            }
        },
        {"$group": {"_id": "$tenant_id", "count": {"$sum": 1}}},
    ]
    cursor = await db.jobs.aggregate(pipeline)
    async for row in cursor:
        queue_depth[str(row["_id"])] = int(row["count"])

    claims = await db.audit_events.count_documents(
        {"action": "job_claimed", "created_at": {"$gte": window_start}}
    )
    retries = await db.audit_events.count_documents(
        {"action": "job_retry_scheduled", "created_at": {"$gte": window_start}}
    )
    lease_expiries = await db.audit_events.count_documents(
        {
            "$or": [
                {"action": "lease_expired"},
                {"action": "job_dead", "details.reason": "lease_expired_final"},
            ],
            "created_at": {"$gte": window_start},
        }
    )

    wait_samples: list[float] = []
    async for job in db.jobs.find(
        {
            "status": {"$in": [JobStatus.succeeded.value, JobStatus.running.value]},
            "claimed_at": {"$ne": None},
            "created_at": {"$gte": window_start},
        },
        projection={"created_at": 1, "claimed_at": 1},
        limit=200,
    ):
        created = ensure_aware(job["created_at"])
        claimed = ensure_aware(job["claimed_at"])
        wait_samples.append((claimed - created).total_seconds())

    avg_wait = sum(wait_samples) / len(wait_samples) if wait_samples else None
    claim_rate = claims / 300.0  # per second over 5 minutes

    return {
        "queue_depth_by_tenant": queue_depth,
        "claim_rate": claim_rate,
        "retry_count": retries,
        "lease_expiries": lease_expiries,
        "avg_wait_seconds": avg_wait,
    }
