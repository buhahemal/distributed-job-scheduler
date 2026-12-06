"""Capture MongoDB explain() for the claim query (DSA proof)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from app.config import get_settings
from app.db import connect, disconnect, get_db, get_db_now
from app.logging_utils import setup_logging


async def run_explain() -> dict[str, Any]:
    setup_logging()
    settings = get_settings()
    await connect(settings)
    db = get_db()
    now = await get_db_now(db)

    # Ensure at least one claimable doc exists for a realistic plan
    await db.jobs.update_one(
        {"_id": "explain-probe-job"},
        {
            "$set": {
                "tenant_id": "tenant-alpha",
                "type": "echo",
                "payload": {},
                "priority": 5,
                "cost": 1,
                "status": "pending",
                "run_at": now,
                "is_claimable": True,
                "claimable_at": now,
                "attempt_count": 0,
                "max_attempts": 3,
                "timeout_seconds": 300,
                "fencing_token": 0,  # nosec B105
                "depends_on": [],
                "pending_parent_ids": [],
                "errors": [],
                "created_at": now,
                "updated_at": now,
            }
        },
        upsert=True,
    )

    cursor = db.jobs.find(
        {
            "tenant_id": "tenant-alpha",
            "is_claimable": True,
            "claimable_at": {"$lte": now},
        }
    ).sort([("priority", -1), ("claimable_at", 1), ("created_at", 1)])

    explanation = dict(await cursor.explain())
    await disconnect()
    return explanation


def main() -> None:
    explanation = asyncio.run(run_explain())
    out = Path("docs/explain_claim.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(explanation, indent=2, default=str), encoding="utf-8")
    print(json.dumps(explanation, indent=2, default=str))


if __name__ == "__main__":
    main()
