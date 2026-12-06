"""Concurrency: parent finish races, cascade policies, workflow atomicity."""

from __future__ import annotations

import asyncio

import pytest
from httpx import AsyncClient

from app.db import get_db
from app.models import WorkflowCreate, WorkflowJobSpec
from app.services import claiming as claiming_service
from app.services import dag as dag_service
from tests.helpers import auth, wait_for


async def _finish_specific(job_id: str, worker: str, *, fail: bool = False) -> None:
    for _ in range(50):
        job = await claiming_service.claim_next_job(worker)
        if job is None:
            stored = await get_db().jobs.find_one({"_id": job_id})
            if stored and stored["status"] in ("succeeded", "dead", "canceled"):
                return
            await asyncio.sleep(0.02)
            continue
        if str(job["_id"]) != job_id:
            # Put non-target jobs back; never "skip-complete" a newly unblocked child.
            await claiming_service.release_lease_clean(
                str(job["_id"]), int(job["fencing_token"]), worker
            )
            continue
        if fail:
            await claiming_service.complete_failure(
                job_id, int(job["fencing_token"]), worker, "boom", permanent=True
            )
        else:
            await claiming_service.complete_success(
                job_id, int(job["fencing_token"]), worker, {"ok": True}
            )
        return
    raise AssertionError(f"job {job_id} not claimed/finished")


@pytest.mark.asyncio
async def test_parents_finish_together_unblock_once_twenty_rounds() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None

    for round_i in range(20):
        await db.jobs.delete_many({"tenant_id": "tenant-alpha"})
        await db.scheduler_state.update_one(
            {"_id": "global"}, {"$set": {"system_vtime": 0.0}}, upsert=True
        )
        await db.tenants.update_one(
            {"_id": "tenant-alpha"},
            {"$set": {"has_ready_now": False, "virtual_time": 0.0, "ready_seq": 0}},
        )
        _docs, ids = await dag_service.create_workflow(
            tenant,
            WorkflowCreate(
                jobs=[
                    WorkflowJobSpec(key="p1", type="echo", payload={"r": round_i}),
                    WorkflowJobSpec(key="p2", type="echo", payload={"r": round_i}),
                    WorkflowJobSpec(
                        key="child", type="echo", payload={}, depends_on=["p1", "p2"]
                    ),
                ]
            ),
        )
        child_id = ids["child"]
        await asyncio.gather(
            _finish_specific(ids["p1"], f"p1w-{round_i}"),
            _finish_specific(ids["p2"], f"p2w-{round_i}"),
        )

        for pid in (ids["p1"], ids["p2"]):
            p = await db.jobs.find_one({"_id": pid})
            assert p is not None and p["status"] == "succeeded", (round_i, pid, p)

        async def unblocked(cid: str = child_id) -> bool:
            c = await db.jobs.find_one({"_id": cid})
            return bool(
                c
                and c["status"] in ("pending", "running", "succeeded")
                and not c.get("pending_parent_ids")
            )

        await wait_for(unblocked, timeout=5.0)
        child = await db.jobs.find_one({"_id": child_id})
        assert child is not None
        assert child["status"] in ("pending", "running", "succeeded")
        assert child.get("pending_parent_ids") == []


@pytest.mark.asyncio
async def test_cascade_policies_diamond() -> None:
    db = get_db()
    tenant = await db.tenants.find_one({"_id": "tenant-alpha"})
    assert tenant is not None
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
    await _finish_specific(ids["root"], "failer", fail=True)
    for key in ("a", "b", "c"):
        j = await db.jobs.find_one({"_id": ids[key]})
        assert j is not None
        assert j["status"] == "canceled"
        assert j.get("canceled_by_parent_id")


@pytest.mark.asyncio
async def test_workflow_limit_and_validation_atomicity(
    client: AsyncClient, keys: dict[str, str]
) -> None:
    too_many = [{"key": f"k{i}", "type": "echo", "payload": {}} for i in range(501)]
    r = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={"jobs": too_many},
    )
    assert r.status_code == 422
    assert await get_db().jobs.count_documents({"tenant_id": "tenant-alpha"}) == 0

    r2 = await client.post(
        "/workflows",
        headers=auth(None, keys["tenant-alpha"]),
        json={
            "jobs": [
                {"key": "a", "type": "echo", "payload": {}, "depends_on": ["b"]},
                {"key": "b", "type": "echo", "payload": {}, "depends_on": ["a"]},
            ]
        },
    )
    assert r2.status_code == 422
    assert await get_db().jobs.count_documents({"tenant_id": "tenant-alpha"}) == 0
