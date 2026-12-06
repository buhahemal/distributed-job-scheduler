"""Idempotent seed of demo tenants."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from typing import TypedDict

from app.auth import hash_api_key
from app.config import get_settings
from app.db import FAR_FUTURE, connect, disconnect, get_db
from app.logging_utils import setup_logging

logger = logging.getLogger(__name__)


class DemoTenantSpec(TypedDict):
    _id: str
    name: str
    api_key: str
    weight: int


# Demo tenants — plaintext keys listed in README; stored hashed.
DEMO_TENANTS: list[DemoTenantSpec] = [
    {
        "_id": "tenant-alpha",
        "name": "Alpha",
        "api_key": "demo-alpha-key-11111111",
        "weight": 1,
    },
    {
        "_id": "tenant-beta",
        "name": "Beta",
        "api_key": "demo-beta-key-22222222",
        "weight": 1,
    },
    {
        "_id": "tenant-gamma",
        "name": "Gamma",
        "api_key": "demo-gamma-key-33333333",
        "weight": 3,
    },
]


async def seed() -> None:
    setup_logging()
    settings = get_settings()
    await connect(settings)
    db = get_db()
    now = datetime.now(UTC)
    for tenant in DEMO_TENANTS:
        await db.tenants.update_one(
            {"_id": tenant["_id"]},
            {
                "$set": {
                    "name": tenant["name"],
                    "api_key_hash": hash_api_key(tenant["api_key"]),
                    "weight": tenant["weight"],
                    "updated_at": now,
                },
                "$setOnInsert": {
                    "virtual_time": 0.0,
                    "has_ready_now": False,
                    "next_delayed_at": FAR_FUTURE,
                    "ready_seq": 0,
                    "max_concurrent_jobs": 0,
                    "rate_limit_per_sec": 0.0,
                    "created_at": now,
                },
            },
            upsert=True,
        )
        logger.info("Seeded tenant %s weight=%s", tenant["_id"], tenant["weight"])
    await db.scheduler_state.update_one(
        {"_id": "global"},
        {"$setOnInsert": {"system_vtime": 0.0}},
        upsert=True,
    )
    await disconnect()


def main() -> None:
    asyncio.run(seed())


if __name__ == "__main__":
    main()
