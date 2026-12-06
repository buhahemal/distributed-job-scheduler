"""DAG workflows, cycle detection, unblock, cascade policies."""

from __future__ import annotations

import asyncio

import pytest
from httpx import AsyncClient

from app.db import get_db
from app.services import claiming as claiming_service
from app.services import dag as dag_service
from tests.helpers import auth, wait_for


@pytest.mark.asyncio
async def test_cycle_and_self_dependency_rejected(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    r = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={
            "jobs": [
                {"key": "a", "type": "echo", "payload": {}, "depends_on": ["b"]},
                {"key": "b", "type": "echo", "payload": {}, "depends_on": ["c"]},
                {"key": "c", "type": "echo", "payload": {}, "depends_on": ["a"]},
            ]
        },
    )
    assert r.status_code == 422
    msg = r.json()["error"]["message"]
    assert "a" in msg and "->" in msg

    r2 = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={
            "jobs": [
                {"key": "x", "type": "echo", "payload": {}, "depends_on": ["x"]},
            ]
        },
    )
    assert r2.status_code == 422
    assert "x -> x" in r2.json()["error"]["message"]


@pytest.mark.asyncio
async def test_unknown_key_rejected(client: AsyncClient, keys: dict[str, str]) -> None:
    r = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={
            "jobs": [
                {"key": "a", "type": "echo", "payload": {}, "depends_on": ["missing"]},
            ]
        },
    )
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_parents_finishing_together_unblock_child_once() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    from app.models import WorkflowCreate, WorkflowJobSpec

    _docs, key_to_id = await dag_service.create_workflow(
        tenant,
        WorkflowCreate(
            jobs=[
                WorkflowJobSpec(key="p1", type="echo", payload={"p": 1}),
                WorkflowJobSpec(key="p2", type="echo", payload={"p": 2}),
                WorkflowJobSpec(
                    key="child",
                    type="echo",
                    payload={"c": 1},
                    depends_on=["p1", "p2"],
                ),
            ]
        ),
    )
    child_id = key_to_id["child"]
    child = await db.jobs.find_one({"_id": child_id})
    assert child is not None
    assert child["status"] == "blocked"

    # Claim and succeed both parents concurrently
    async def finish_parent(key: str) -> None:
        # Keep claiming until we get this parent
        for _ in range(20):
            job = await claiming_service.claim_next_job(f"w-{key}")
            if job and str(job["_id"]) == key_to_id[key]:
                await claiming_service.complete_success(
                    str(job["_id"]), int(job["fencing_token"]), f"w-{key}", {"ok": key}
                )
                return
            if job:
                await claiming_service.complete_success(
                    str(job["_id"]), int(job["fencing_token"]), f"w-{key}", {"other": True}
                )
        raise AssertionError(f"parent {key} not claimed")

    await asyncio.gather(finish_parent("p1"), finish_parent("p2"))

    async def unblocked() -> bool:
        c = await db.jobs.find_one({"_id": child_id})
        return bool(c and c["status"] == "pending" and c.get("pending_parent_ids") == [])

    await wait_for(unblocked, timeout=5.0)
    # Exactly once: still pending (not running twice somehow)
    c = await db.jobs.find_one({"_id": child_id})
    assert c is not None
    assert c["status"] == "pending"


@pytest.mark.asyncio
async def test_cascade_cancel_hold_continue() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
    from app.models import WorkflowCreate, WorkflowJobSpec

    # cancel policy diamond
    _docs, ids = await dag_service.create_workflow(
        tenant,
        WorkflowCreate(
            jobs=[
                WorkflowJobSpec(key="root", type="fail", payload={"permanent": True}),
                WorkflowJobSpec(
                    key="a",
                    type="echo",
                    payload={},
                    depends_on=["root"],
                    on_parent_failure="cancel",
                ),
                WorkflowJobSpec(
                    key="b",
                    type="echo",
                    payload={},
                    depends_on=["root"],
                    on_parent_failure="cancel",
                ),
                WorkflowJobSpec(
                    key="c",
                    type="echo",
                    payload={},
                    depends_on=["a", "b"],
                    on_parent_failure="cancel",
                ),
            ]
        ),
    )
    root = await claiming_service.claim_next_job("failer")
    assert root is not None
    assert str(root["_id"]) == ids["root"]
    await claiming_service.complete_failure(
        str(root["_id"]),
        int(root["fencing_token"]),
        "failer",
        "boom",
        permanent=True,
    )
    for key in ("a", "b", "c"):
        j = await db.jobs.find_one({"_id": ids[key]})
        assert j is not None
        assert j["status"] == "canceled"
        assert j.get("canceled_by_parent_id")

    # hold: child stays blocked; replay parent then succeeds -> child continues
    _docs2, ids2 = await dag_service.create_workflow(
        tenant,
        WorkflowCreate(
            jobs=[
                WorkflowJobSpec(key="p", type="fail", payload={"permanent": True}, max_attempts=1),
                WorkflowJobSpec(
                    key="child",
                    type="echo",
                    payload={},
                    depends_on=["p"],
                    on_parent_failure="hold",
                ),
            ]
        ),
    )
    p = await claiming_service.claim_next_job("hold-w")
    assert p is not None
    assert str(p["_id"]) == ids2["p"]
    await claiming_service.complete_failure(
        str(p["_id"]), int(p["fencing_token"]), "hold-w", "x", permanent=True
    )
    child = await db.jobs.find_one({"_id": ids2["child"]})
    assert child is not None
    assert child["status"] == "blocked"
    assert ids2["p"] in [str(x) for x in child.get("pending_parent_ids", [])]

    await claiming_service.replay_dlq(tenant, ids2["p"])
    p2 = None
    for _ in range(20):
        job = await claiming_service.claim_next_job("hold-w2")
        assert job is not None
        if str(job["_id"]) == ids2["p"]:
            p2 = job
            break
        await claiming_service.complete_success(
            str(job["_id"]), int(job["fencing_token"]), "hold-w2", {"skip": True}
        )
    assert p2 is not None
    await claiming_service.complete_success(
        str(p2["_id"]), int(p2["fencing_token"]), "hold-w2", {"ok": True}
    )
    await wait_for(
        lambda: _status(ids2["child"], "pending"),
        timeout=5.0,
    )

    # continue: child runs despite parent failure
    _docs3, ids3 = await dag_service.create_workflow(
        tenant,
        WorkflowCreate(
            jobs=[
                WorkflowJobSpec(key="p", type="fail", payload={"permanent": True}, max_attempts=1),
                WorkflowJobSpec(
                    key="child",
                    type="echo",
                    payload={},
                    depends_on=["p"],
                    on_parent_failure="continue",
                ),
            ]
        ),
    )
    p = None
    for _ in range(20):
        job = await claiming_service.claim_next_job("cont-w")
        assert job is not None
        if str(job["_id"]) == ids3["p"]:
            p = job
            break
        await claiming_service.complete_success(
            str(job["_id"]), int(job["fencing_token"]), "cont-w", {"skip": True}
        )
    assert p is not None
    await claiming_service.complete_failure(
        str(p["_id"]), int(p["fencing_token"]), "cont-w", "x", permanent=True
    )
    await wait_for(lambda: _status(ids3["child"], "pending"), timeout=5.0)


async def _status(job_id: str, expected: str) -> bool:
    j = await get_db().jobs.find_one({"_id": job_id})
    return bool(j and j["status"] == expected)
