"""DAG workflows: cycle detection, transactional create, unblock, cascade."""

from __future__ import annotations

from collections import deque
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from pymongo import ReturnDocument
from pymongo.asynchronous.database import AsyncDatabase

from app.db import ensure_aware, get_client, get_db, get_db_now
from app.errors import AppError
from app.models import JobCreate, JobStatus, WorkflowCreate, WorkflowJobSpec
from app.services import audit as audit_service
from app.services import fairness as fairness_service
from app.services.jobs import build_job_doc

WHITE, GRAY, BLACK = 0, 1, 2


def detect_cycle(jobs: list[WorkflowJobSpec]) -> str | None:
    """
    Iterative 3-color DFS cycle detection. Returns path string like 'a -> b -> c -> a' or None.
    Time: O(V + E), Space: O(V) without Python recursion-depth limits.
    """
    graph: dict[str, list[str]] = {j.key: list(j.depends_on) for j in jobs}
    keys = set(graph)
    for j in jobs:
        for dep in j.depends_on:
            if dep not in keys:
                raise AppError(422, "invalid_dependency", f"Unknown local key: {dep}")
        if j.key in j.depends_on:
            return f"{j.key} -> {j.key}"

    color: dict[str, int] = {k: WHITE for k in keys}
    parent: dict[str, str | None] = {k: None for k in keys}

    for start in (j.key for j in jobs):
        if color[start] != WHITE:
            continue
        stack: list[tuple[str, int]] = [(start, 0)]
        color[start] = GRAY
        while stack:
            u, idx = stack[-1]
            neighbors = graph[u]
            if idx >= len(neighbors):
                color[u] = BLACK
                stack.pop()
                continue
            stack[-1] = (u, idx + 1)
            v = neighbors[idx]
            if color[v] == GRAY:
                path = [v]
                cur: str | None = u
                while cur is not None and cur != v:
                    path.append(cur)
                    cur = parent.get(cur)
                path.append(v)
                path.reverse()
                return " -> ".join(path)
            if color[v] == WHITE:
                parent[v] = u
                color[v] = GRAY
                stack.append((v, 0))
    return None


async def create_workflow(
    tenant: dict[str, Any],
    body: WorkflowCreate,
    *,
    db: AsyncDatabase[Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    database = db if db is not None else get_db()
    tenant_id = str(tenant["_id"])

    if len(body.jobs) > 500:
        raise AppError(422, "too_many_jobs", "Workflow limited to 500 jobs")

    keys = [j.key for j in body.jobs]
    if len(keys) != len(set(keys)):
        raise AppError(422, "duplicate_key", "Workflow job keys must be unique")

    cycle = detect_cycle(body.jobs)
    if cycle:
        raise AppError(422, "cycle_detected", f"Workflow contains a cycle: {cycle}")

    key_to_id = {j.key: str(uuid4()) for j in body.jobs}
    docs: list[dict[str, Any]] = []
    now = await get_db_now(database)

    for spec in body.jobs:
        parent_ids = [key_to_id[k] for k in spec.depends_on]
        create = JobCreate(
            type=spec.type,
            payload=spec.payload,
            priority=spec.priority,
            run_at=spec.run_at,
            delay_seconds=spec.delay_seconds,
            max_attempts=spec.max_attempts,
            timeout_seconds=spec.timeout_seconds,
            depends_on=parent_ids,
            on_parent_failure=spec.on_parent_failure,
            cost=spec.cost,
        )
        doc = await build_job_doc(
            database,
            tenant_id=tenant_id,
            body=create,
            parent_ids=parent_ids,
            job_id=key_to_id[spec.key],
            now=now,
        )
        docs.append(doc)

    client = get_client()
    async with client.start_session() as session, await session.start_transaction():
        if docs:
            await database.jobs.insert_many(docs, session=session)

    await fairness_service.on_jobs_enqueued_batch(database, tenant_id, docs, now=now)
    await audit_service.record(
        database,
        tenant_id=tenant_id,
        action="workflow_created",
        job_id=None,
        details={"count": len(docs), "keys": list(key_to_id.keys())},
    )
    return docs, key_to_id


async def on_parent_succeeded(db: AsyncDatabase[Any], parent: dict[str, Any]) -> None:
    """Pull parent from children pending lists; unblock when empty."""
    tenant_id = str(parent["tenant_id"])
    parent_id = str(parent["_id"])
    now = await get_db_now(db)

    cursor = db.jobs.find(
        {
            "tenant_id": tenant_id,
            "depends_on": parent_id,
            "status": {"$in": [JobStatus.blocked.value, JobStatus.pending.value]},
        }
    )
    async for child in cursor:
        await _release_parent(db, child, parent_id, now, treat_as_success=True)


async def release_parent_by_id(
    db: AsyncDatabase[Any],
    child: dict[str, Any],
    parent_id: str,
    now: datetime,
) -> None:
    await _release_parent(db, child, parent_id, now, treat_as_success=True)


async def _release_parent(
    db: AsyncDatabase[Any],
    child: dict[str, Any],
    parent_id: str,
    now: datetime,
    *,
    treat_as_success: bool,
) -> None:
    """Atomically pull a parent and unblock the child if no parents remain."""
    _ = treat_as_success
    child_id = str(child["_id"])
    raw_run_at = child.get("run_at") or now
    run_at = ensure_aware(raw_run_at) if isinstance(raw_run_at, datetime) else now
    if run_at.tzinfo is None:
        run_at = run_at.replace(tzinfo=UTC)

    # Single pipeline update: pull parent, and if blocked with no parents left -> pending.
    updated = await db.jobs.find_one_and_update(
        {
            "_id": child_id,
            "pending_parent_ids": parent_id,
            "status": {"$in": [JobStatus.blocked.value, JobStatus.pending.value]},
        },
        [
            {
                "$set": {
                    "pending_parent_ids": {
                        "$filter": {
                            "input": {"$ifNull": ["$pending_parent_ids", []]},
                            "as": "pid",
                            "cond": {"$ne": ["$$pid", parent_id]},
                        }
                    },
                    "updated_at": now,
                }
            },
            {
                "$set": {
                    "status": {
                        "$cond": [
                            {
                                "$and": [
                                    {"$eq": ["$status", JobStatus.blocked.value]},
                                    {"$eq": [{"$size": "$pending_parent_ids"}, 0]},
                                ]
                            },
                            JobStatus.pending.value,
                            "$status",
                        ]
                    },
                    "is_claimable": {
                        "$cond": [
                            {
                                "$and": [
                                    {"$eq": ["$status", JobStatus.blocked.value]},
                                    {"$eq": [{"$size": "$pending_parent_ids"}, 0]},
                                ]
                            },
                            True,
                            "$is_claimable",
                        ]
                    },
                    "claimable_at": {
                        "$cond": [
                            {
                                "$and": [
                                    {"$eq": ["$status", JobStatus.blocked.value]},
                                    {"$eq": [{"$size": "$pending_parent_ids"}, 0]},
                                ]
                            },
                            run_at,
                            "$claimable_at",
                        ]
                    },
                }
            },
        ],
        return_document=ReturnDocument.AFTER,
    )
    if updated is None:
        return
    if (
        updated.get("status") == JobStatus.pending.value
        and updated.get("is_claimable")
        and not updated.get("pending_parent_ids")
    ):
        await fairness_service.on_job_enqueued(db, str(updated["tenant_id"]), updated)


async def cascade_from_parent(
    db: AsyncDatabase,
    *,
    tenant_id: str,
    parent_id: str,
    parent_outcome: str,
) -> None:
    """
    Apply on_parent_failure policies when a parent fails or is canceled.
    Uses iterative BFS with a visited set so diamond descendants are handled once.
    """
    now = await get_db_now(db)
    queue: deque[str] = deque([parent_id])
    visited: set[str] = set()

    while queue:
        current_id = queue.popleft()
        if current_id in visited:
            continue
        visited.add(current_id)

        cursor = db.jobs.find(
            {
                "tenant_id": tenant_id,
                "depends_on": current_id,
                "status": {"$in": [JobStatus.blocked.value, JobStatus.pending.value]},
            }
        )
        async for child in cursor:
            child_id = str(child["_id"])
            policy = child.get("on_parent_failure", "cancel")

            if policy == "hold":
                # Stay blocked; if this was the failing parent, leave pending_parent_ids as-is
                # so a replayed parent can later succeed and unblock.
                continue

            if policy == "continue":
                # Treat failed/canceled parent as satisfied for this child.
                await _release_parent(db, child, current_id, now, treat_as_success=True)
                # If child becomes pending, no further cascade from cancel.
                continue

            # cancel (default): cancel child and cascade to descendants
            canceled = await db.jobs.find_one_and_update(
                {
                    "_id": child_id,
                    "tenant_id": tenant_id,
                    "status": {"$in": [JobStatus.blocked.value, JobStatus.pending.value]},
                },
                {
                    "$set": {
                        "status": JobStatus.canceled.value,
                        "is_claimable": False,
                        "claimable_at": None,
                        "canceled_by_parent_id": (
                            parent_id if current_id == parent_id else current_id
                        ),
                        "updated_at": now,
                        "finished_at": now,
                    }
                },
                return_document=ReturnDocument.AFTER,
            )
            if canceled is not None:
                queue.append(child_id)
                await audit_service.record(
                    db,
                    tenant_id=tenant_id,
                    action="job_canceled",
                    job_id=child_id,
                    details={"cascade_from": current_id, "root_parent": parent_id},
                )

    await fairness_service.refresh_tenant_ready_flags(db, tenant_id)
