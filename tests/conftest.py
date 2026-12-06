"""Shared fixtures: real MongoDB, seeded tenants, FastAPI client, short leases."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

# Short timings for tests (must be set before app imports settings cache in some paths)
os.environ.setdefault(
    "MONGO_URI",
    "mongodb://127.0.0.1:27017/?replicaSet=rs0&directConnection=true",
)
os.environ.setdefault("MONGO_DB", "datastride_test")
os.environ["LEASE_SECONDS"] = os.environ.get("LEASE_SECONDS", "0.3")
os.environ["HEARTBEAT_SECONDS"] = os.environ.get("HEARTBEAT_SECONDS", "0.1")
os.environ["RETRY_BASE_SECONDS"] = os.environ.get("RETRY_BASE_SECONDS", "0.1")
os.environ["RETRY_CAP_SECONDS"] = os.environ.get("RETRY_CAP_SECONDS", "2")
os.environ["POLL_MIN_MS"] = "10"
os.environ["POLL_MAX_MS"] = "30"

from app.auth import hash_api_key
from app.cli.seed import DEMO_TENANTS
from app.config import get_settings
from app.db import FAR_FUTURE, connect, disconnect, get_db
from app.main import app


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers",
        "stress: long-running throughput/soak benchmarks (excluded from default make test)",
    )


@pytest_asyncio.fixture(autouse=True)
async def fresh_db() -> AsyncIterator[None]:
    get_settings.cache_clear()
    settings = get_settings()
    await connect(settings, retries=60)
    db = get_db()
    for name in ("jobs", "schedules", "audit_events", "tenants", "scheduler_state"):
        await db[name].delete_many({})
    now = __import__("datetime").datetime.now(__import__("datetime").UTC)
    for tenant in DEMO_TENANTS:
        await db.tenants.insert_one(
            {
                "_id": tenant["_id"],
                "name": tenant["name"],
                "api_key_hash": hash_api_key(tenant["api_key"]),
                "weight": tenant["weight"],
                "virtual_time": 0.0,
                "has_ready_now": False,
                "next_delayed_at": FAR_FUTURE,
                "ready_seq": 0,
                "max_concurrent_jobs": 0,
                "rate_limit_per_sec": 0.0,
                "created_at": now,
                "updated_at": now,
            }
        )
    await db.scheduler_state.insert_one({"_id": "global", "system_vtime": 0.0})
    yield
    await disconnect()
    get_settings.cache_clear()


@pytest_asyncio.fixture
async def client() -> AsyncIterator[AsyncClient]:
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.fixture
def keys() -> dict[str, str]:
    return {t["_id"]: t["api_key"] for t in DEMO_TENANTS}
