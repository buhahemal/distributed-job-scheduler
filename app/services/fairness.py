"""Start-Time Fair Queueing (SFQ) shared in MongoDB."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase

from app.config import get_settings
from app.db import FAR_FUTURE, ensure_aware, get_db_now
from app.errors import AppError

logger = logging.getLogger(__name__)


async def on_job_enqueued(
    db: AsyncDatabase[Any],
    tenant_id: str,
    job: dict[str, Any],
    *,
    now: datetime | None = None,
) -> None:
    """Update tenant ready flags after a job becomes pending/claimable."""
    if not job.get("is_claimable"):
        return
    claimable_at = job.get("claimable_at")
    if claimable_at is None:
        return
    current_now = now or await get_db_now(db)
    if ensure_aware(claimable_at) <= current_now:
        await db.tenants.update_one(
            {"_id": tenant_id},
            {
                "$set": {"has_ready_now": True, "updated_at": current_now},
                "$inc": {"ready_seq": 1},
            },
        )
    else:
        await db.tenants.update_one(
            {"_id": tenant_id},
            {
                "$min": {"next_delayed_at": claimable_at},
                "$set": {"updated_at": current_now},
                "$inc": {"ready_seq": 1},
            },
        )


async def on_jobs_enqueued_batch(
    db: AsyncDatabase[Any],
    tenant_id: str,
    jobs: list[dict[str, Any]],
    *,
    now: datetime | None = None,
) -> None:
    """Batch-update tenant ready flags after inserting a workflow."""
    claimables = [j for j in jobs if j.get("is_claimable") and j.get("claimable_at") is not None]
    if not claimables:
        return
    current_now = now or await get_db_now(db)
    ready_now = False
    earliest_delayed: datetime | None = None
    for job in claimables:
        cat = ensure_aware(job["claimable_at"])
        if cat <= current_now:
            ready_now = True
            break
        if earliest_delayed is None or cat < earliest_delayed:
            earliest_delayed = cat

    if ready_now:
        await db.tenants.update_one(
            {"_id": tenant_id},
            {
                "$set": {"has_ready_now": True, "updated_at": current_now},
                "$inc": {"ready_seq": 1},
            },
        )
    elif earliest_delayed is not None:
        await db.tenants.update_one(
            {"_id": tenant_id},
            {
                "$min": {"next_delayed_at": earliest_delayed},
                "$set": {"updated_at": current_now},
                "$inc": {"ready_seq": 1},
            },
        )


async def promote_delayed_tenants(
    db: AsyncDatabase[Any],
    *,
    now: datetime | None = None,
) -> None:
    """Mark tenants whose delayed jobs have become due."""
    current_now = now or await get_db_now(db)
    await db.tenants.update_many(
        {
            "has_ready_now": False,
            "next_delayed_at": {"$lte": current_now},
        },
        {
            "$set": {
                "has_ready_now": True,
                "next_delayed_at": FAR_FUTURE,
                "updated_at": current_now,
            },
            "$inc": {"ready_seq": 1},
        },
    )


async def refresh_tenant_ready_flags(db: AsyncDatabase[Any], tenant_id: str) -> None:
    """Recompute has_ready_now / next_delayed_at without clobbering concurrent enqueues."""
    for _ in range(5):
        tenant = await db.tenants.find_one({"_id": tenant_id}, projection={"ready_seq": 1})
        if tenant is None:
            return
        has_seq = "ready_seq" in tenant
        seq = int(tenant.get("ready_seq", 0))
        seq_filter: dict[str, Any] = (
            {"ready_seq": seq} if has_seq else {"ready_seq": {"$exists": False}}
        )

        now = await get_db_now(db)
        ready = await db.jobs.find_one(
            {
                "tenant_id": tenant_id,
                "is_claimable": True,
                "claimable_at": {"$lte": now},
            },
            projection={"_id": 1},
        )
        if ready is not None:
            res = await db.tenants.update_one(
                {"_id": tenant_id, **seq_filter},
                {"$set": {"has_ready_now": True, "updated_at": now}},
            )
        else:
            next_delayed = await db.jobs.find_one(
                {
                    "tenant_id": tenant_id,
                    "is_claimable": True,
                    "claimable_at": {"$gt": now},
                },
                sort=[("claimable_at", 1)],
                projection={"claimable_at": 1},
            )
            next_at = next_delayed["claimable_at"] if next_delayed else FAR_FUTURE
            res = await db.tenants.update_one(
                {"_id": tenant_id, **seq_filter},
                {
                    "$set": {
                        "has_ready_now": False,
                        "next_delayed_at": next_at,
                        "updated_at": now,
                    }
                },
            )
        if res.matched_count > 0:
            return


async def select_tenant_for_claim(
    db: AsyncDatabase[Any],
    *,
    max_cas_retries: int = 16,
) -> dict[str, Any] | None:
    """
    Atomically pick the ready tenant with the lowest virtual_time (SFQ).

    start_tag = max(system_vtime, tenant.virtual_time)
    tenant.virtual_time = start_tag + (1 / weight)   # cost applied later per job
    system_vtime = start_tag
    Temporary cost=1 advance; adjusted after claim with actual job cost.
    """
    await promote_delayed_tenants(db)

    for _ in range(max_cas_retries):
        now = await get_db_now(db)
        state = await db.scheduler_state.find_one({"_id": "global"})
        system_vtime = float(state["system_vtime"]) if state else 0.0

        tenant = await db.tenants.find_one(
            {"has_ready_now": True},
            sort=[("virtual_time", 1)],
        )
        if tenant is None:
            return None

        weight = max(float(tenant.get("weight", 1)), 0.0001)
        start_tag = max(system_vtime, float(tenant.get("virtual_time", 0.0)))
        new_vtime = start_tag + (1.0 / weight)

        updated = await db.tenants.find_one_and_update(
            {
                "_id": tenant["_id"],
                "has_ready_now": True,
                "virtual_time": tenant.get("virtual_time", 0.0),
            },
            {
                "$set": {
                    "virtual_time": new_vtime,
                    "sfq_last_start": start_tag,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )
        if updated is None:
            # Concurrent worker updated this tenant's virtual_time or ready flag; retry.
            continue

        await db.scheduler_state.update_one(
            {"_id": "global"},
            {"$max": {"system_vtime": start_tag}},
            upsert=True,
        )
        updated["_sfq_start_tag"] = start_tag
        updated["_sfq_new_vtime"] = new_vtime
        updated["_sfq_reserved_cost"] = 1.0
        updated["_sfq_weight"] = weight
        return dict(updated)
    return None


async def adjust_tenant_cost(
    db: AsyncDatabase[Any],
    tenant: dict[str, Any],
    *,
    actual_cost: float,
) -> None:
    """Correct virtual time if actual job cost != reserved unit cost."""
    reserved = float(tenant.get("_sfq_reserved_cost", 1.0))
    if abs(actual_cost - reserved) < 1e-9:
        return
    weight = max(float(tenant.get("weight", 1)), 0.0001)
    delta = (actual_cost - reserved) / weight
    await db.tenants.update_one(
        {"_id": tenant["_id"]},
        {"$inc": {"virtual_time": delta}},
    )


async def refund_tenant_selection(db: AsyncDatabase[Any], tenant: dict[str, Any]) -> None:
    """Undo SFQ reservation when the selected tenant had no claimable job."""
    start_tag = float(tenant.get("_sfq_start_tag", 0.0))
    new_vtime = float(tenant.get("_sfq_new_vtime", start_tag))
    weight = float(tenant.get("_sfq_weight", max(float(tenant.get("weight", 1)), 0.0001)))
    now = await get_db_now(db)

    rolled_back = await db.tenants.find_one_and_update(
        {"_id": tenant["_id"], "virtual_time": new_vtime},
        {"$set": {"virtual_time": start_tag, "updated_at": now}},
        return_document=ReturnDocument.AFTER,
    )
    if rolled_back is None:
        # Concurrent reservation or cost adjustment occurred; subtract our 1/weight only if
        # system_vtime did not supersede our reservation.
        await db.tenants.update_one(
            {"_id": tenant["_id"], "sfq_last_start": {"$lte": new_vtime}},
            {"$inc": {"virtual_time": -(1.0 / weight)}, "$set": {"updated_at": now}},
        )
    await refresh_tenant_ready_flags(db, str(tenant["_id"]))


async def check_rate_and_concurrency(
    db: AsyncDatabase[Any],
    tenant: dict[str, Any],
    *,
    batch_size: int = 1,
) -> None:
    """Optional per-tenant limits; raise 429 when exceeded."""
    settings = get_settings()
    max_concurrent = int(
        tenant.get("max_concurrent_jobs") or settings.default_max_concurrent_jobs or 0
    )
    if max_concurrent > 0:
        running = await db.jobs.count_documents({"tenant_id": tenant["_id"], "status": "running"})
        if running >= max_concurrent:
            raise AppError(429, "rate_limited", "Too many concurrent running jobs")

    rate = float(tenant.get("rate_limit_per_sec") or settings.default_rate_limit_per_sec or 0.0)
    if rate > 0:
        now = await get_db_now(db)
        window_start = datetime.fromtimestamp(now.timestamp() - 1.0, tz=UTC)
        created = await db.jobs.count_documents(
            {"tenant_id": tenant["_id"], "created_at": {"$gte": window_start}}
        )
        if created + batch_size > rate:
            raise AppError(429, "rate_limited", "Job creation rate limit exceeded")
