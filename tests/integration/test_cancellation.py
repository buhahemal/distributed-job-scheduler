"""Integration: cancel pending/blocked/running, races with heartbeat/success."""

from __future__ import annotations

import asyncio

import pytest
from httpx import AsyncClient

from app.db import get_db
from app.models import JobCreate, WorkflowCreate, WorkflowJobSpec
from app.services import claiming as claiming_service
from app.services import dag as dag_service
from app.services import jobs as jobs_service
from tests.helpers import auth


@pytest.mark.asyncio
async def test_cancel_pending_and_blocked(client: AsyncClient, keys: dict[str, str]) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    pending = await client.post(
        "/jobs",
        headers=auth(None, keys["tenant-alpha"]),
        json={"type": "echo", "payload": {}},
    )
    pid = pending.json()["id"]
    r = await client.post(f"/jobs/{pid}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 200
    assert r.json()["status"] == "canceled"

    _docs, ids = await dag_service.create_workflow(
        tenant,
        WorkflowCreate(
            jobs=[
                WorkflowJobSpec(key="p", type="sleep", payload={"seconds": 30}),
                WorkflowJobSpec(key="c", type="echo", payload={}, depends_on=["p"]),
            ]
        ),
    )
    child_id = ids["c"]
    r2 = await client.post(f"/jobs/{child_id}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r2.status_code == 200
    assert r2.json()["status"] == "canceled"


@pytest.mark.asyncio
async def test_cancel_finished_returns_409(client: AsyncClient, keys: dict[str, str]) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    doc = await jobs_service.create_job(tenant, JobCreate(type="echo", payload={}))
    job = await claiming_service.claim_next_job("fin")
    assert job is not None
    await claiming_service.complete_success(
        str(job["_id"]), int(job["fencing_token"]), "fin", {"ok": True}
    )
    r = await client.post(f"/jobs/{doc['_id']}/cancel", headers=auth(None, keys["tenant-alpha"]))
    assert r.status_code == 409


@pytest.mark.asyncio
async def test_cancel_racing_with_heartbeat_and_success(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    await jobs_service.create_job(
        tenant, JobCreate(type="sleep", payload={"seconds": 10}, max_attempts=3)
    )
    job = await claiming_service.claim_next_job("race-w")
    assert job is not None
    job_id = str(job["_id"])
    token = int(job["fencing_token"])

    async def do_cancel() -> int:
        r = await client.post(f"/jobs/{job_id}/cancel", headers=auth(None, keys["tenant-alpha"]))
        return r.status_code

    async def do_heartbeat() -> str:
        try:
            await claiming_service.heartbeat(job_id, token, "race-w")
        except claiming_service.LeaseLostError:
            return "lost"
        else:
            return "ok"

    async def do_success() -> str:
        try:
            await claiming_service.complete_success(job_id, token, "race-w", {"no": True})
        except claiming_service.LeaseLostError:
            return "lost"
        else:
            return "ok"

    cancel_status, hb, success = await asyncio.gather(do_cancel(), do_heartbeat(), do_success())
    assert cancel_status in (200, 409)
    stored = await db.jobs.find_one({"_id": job_id})
    assert stored is not None
    # Either cancel won (canceled / cancel_requested) or success won first (succeeded+409).
    if stored["status"] == "succeeded":
        assert cancel_status == 409
        assert success == "ok"
    else:
        assert cancel_status == 200
        assert stored["status"] == "canceled" or stored.get("cancel_requested") is True
        assert "lost" in {hb, success} or stored["status"] == "canceled"
    _ = hb
