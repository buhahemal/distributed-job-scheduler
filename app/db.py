"""MongoDB client lifecycle, server clock, and index bootstrap."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import Any

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import ConnectionFailure, OperationFailure, ServerSelectionTimeoutError

from app.config import Settings, get_settings

logger = logging.getLogger(__name__)

# Far-future sentinel so delayed tenants sort correctly (null < Date in BSON).
FAR_FUTURE = datetime(9999, 12, 31, tzinfo=UTC)

_client: AsyncMongoClient[dict[str, Any]] | None = None
_db: AsyncDatabase[dict[str, Any]] | None = None


async def connect(
    settings: Settings | None = None, *, retries: int = 30
) -> AsyncDatabase[dict[str, Any]]:
    """Connect to MongoDB with retries until healthy."""
    global _client, _db
    settings = settings or get_settings()
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            client: AsyncMongoClient[dict[str, Any]] = AsyncMongoClient(
                settings.mongo_uri,
                serverSelectionTimeoutMS=3000,
                uuidRepresentation="standard",
            )
            await client.admin.command("ping")
            db = client[settings.mongo_db]
            await ensure_indexes(db)
            await ensure_scheduler_state(db)
        except (ConnectionFailure, ServerSelectionTimeoutError, OperationFailure) as exc:
            last_err = exc
            logger.warning("MongoDB not ready (attempt %s/%s): %s", attempt, retries, exc)
            await asyncio.sleep(min(2.0, 0.25 * attempt))
        else:
            _client = client
            _db = db
            logger.info("Connected to MongoDB on attempt %s", attempt)
            return db
    raise RuntimeError(f"Could not connect to MongoDB after {retries} attempts: {last_err}")


async def disconnect() -> None:
    global _client, _db
    if _client is not None:
        await _client.close()
    _client = None
    _db = None


def get_client() -> AsyncMongoClient[dict[str, Any]]:
    if _client is None:
        raise RuntimeError("MongoDB client is not connected")
    return _client


def get_db() -> AsyncDatabase[dict[str, Any]]:
    if _db is None:
        raise RuntimeError("MongoDB database is not connected")
    return _db


def ensure_aware(dt: datetime) -> datetime:
    """Normalize datetimes from MongoDB (often naive UTC) to aware UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


async def get_db_now(db: AsyncDatabase[Any] | None = None) -> datetime:
    """Return MongoDB server wall clock (UTC-aware). Never use worker local time."""
    database = db if db is not None else get_db()
    result = await database.command("hello")
    local_time = result.get("localTime")
    if not isinstance(local_time, datetime):
        raise TypeError("MongoDB hello.localTime missing")
    return ensure_aware(local_time)


async def ensure_scheduler_state(db: AsyncDatabase[Any]) -> None:
    await db.scheduler_state.update_one(
        {"_id": "global"},
        {"$setOnInsert": {"system_vtime": 0.0}},
        upsert=True,
    )


async def ensure_indexes(db: AsyncDatabase[Any]) -> None:
    await db.tenants.create_index("api_key_hash", unique=True, name="idx_tenants_api_key_hash")
    await db.tenants.create_index(
        [("has_ready_now", ASCENDING), ("virtual_time", ASCENDING)],
        name="idx_tenants_sfq_ready",
    )
    await db.tenants.create_index(
        [("has_ready_now", ASCENDING), ("next_delayed_at", ASCENDING)],
        name="idx_tenants_delayed",
    )

    await db.jobs.create_index(
        [
            ("tenant_id", ASCENDING),
            ("is_claimable", ASCENDING),
            ("priority", DESCENDING),
            ("claimable_at", ASCENDING),
            ("created_at", ASCENDING),
        ],
        name="idx_jobs_claim",
    )
    await db.jobs.create_index(
        [("status", ASCENDING), ("lease_expires_at", ASCENDING)],
        name="idx_jobs_running_expiry",
        partialFilterExpression={"status": "running"},
    )
    await db.jobs.create_index(
        [("tenant_id", ASCENDING), ("depends_on", ASCENDING)],
        name="idx_jobs_tenant_depends_on",
    )
    await db.jobs.create_index(
        [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
        name="idx_jobs_idempotency",
        unique=True,
        partialFilterExpression={"idempotency_key": {"$type": "string"}},
    )
    await db.jobs.create_index(
        [("schedule_id", ASCENDING), ("scheduled_tick_at", ASCENDING)],
        name="idx_jobs_schedule_tick",
        unique=True,
        partialFilterExpression={"schedule_id": {"$type": "string"}},
    )
    await db.jobs.create_index(
        [
            ("tenant_id", ASCENDING),
            ("created_at", DESCENDING),
            ("_id", DESCENDING),
        ],
        name="idx_jobs_tenant_created",
    )
    await db.jobs.create_index(
        [
            ("tenant_id", ASCENDING),
            ("status", ASCENDING),
            ("created_at", DESCENDING),
            ("_id", DESCENDING),
        ],
        name="idx_jobs_tenant_status_created",
    )
    await db.jobs.create_index(
        [
            ("tenant_id", ASCENDING),
            ("type", ASCENDING),
            ("created_at", DESCENDING),
            ("_id", DESCENDING),
        ],
        name="idx_jobs_tenant_type_created",
    )
    await db.jobs.create_index(
        [
            ("tenant_id", ASCENDING),
            ("status", ASCENDING),
            ("type", ASCENDING),
            ("created_at", DESCENDING),
            ("_id", DESCENDING),
        ],
        name="idx_jobs_tenant_cursor",
    )
    await db.jobs.create_index(
        [("status", ASCENDING), ("created_at", DESCENDING)],
        name="idx_jobs_status_created",
    )

    await db.schedules.create_index(
        [("enabled", ASCENDING), ("next_run_at", ASCENDING)],
        name="idx_schedules_due",
    )
    await db.schedules.create_index(
        [("tenant_id", ASCENDING), ("created_at", DESCENDING)],
        name="idx_schedules_tenant",
    )
    await db.audit_events.create_index(
        [("tenant_id", ASCENDING), ("created_at", DESCENDING), ("_id", DESCENDING)],
        name="idx_audit_tenant_time",
    )
    await db.audit_events.create_index(
        [("action", ASCENDING), ("created_at", DESCENDING)],
        name="idx_audit_action_time",
    )


async def health_check() -> dict[str, Any]:
    db = get_db()
    await db.command("ping")
    now = await get_db_now(db)
    return {"status": "ok", "database": "up", "db_time": now.isoformat()}


# Re-export for convenience in services
__all__ = [
    "FAR_FUTURE",
    "ReturnDocument",
    "connect",
    "disconnect",
    "ensure_aware",
    "ensure_indexes",
    "ensure_scheduler_state",
    "get_client",
    "get_db",
    "get_db_now",
    "health_check",
]
