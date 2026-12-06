"""Per-tenant audit trail."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from pymongo.asynchronous.database import AsyncDatabase

from app.db import get_db_now
from app.services.jobs import decode_cursor, encode_cursor


async def record(
    db: AsyncDatabase[Any],
    *,
    tenant_id: str,
    action: str,
    job_id: str | None,
    details: dict[str, Any] | None = None,
) -> None:
    now = await get_db_now(db)
    await db.audit_events.insert_one(
        {
            "_id": str(uuid4()),
            "tenant_id": tenant_id,
            "action": action,
            "job_id": job_id,
            "details": details or {},
            "created_at": now,
        }
    )


async def list_events(
    db: AsyncDatabase,
    tenant_id: str,
    *,
    cursor: str | None = None,
    limit: int = 50,
) -> tuple[list[dict[str, Any]], str | None]:
    limit = max(1, min(limit, 200))
    query: dict[str, Any] = {"tenant_id": tenant_id}
    if cursor:
        created_at, event_id = decode_cursor(cursor)
        query["$or"] = [
            {"created_at": {"$lt": created_at}},
            {"created_at": created_at, "_id": {"$lt": event_id}},
        ]
    docs = (
        await db.audit_events.find(query)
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
