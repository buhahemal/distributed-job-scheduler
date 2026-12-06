"""Dead-letter queue endpoints."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query

from app.auth import get_current_tenant
from app.models import JobListOut, JobOut
from app.services import claiming as claiming_service
from app.services import jobs as jobs_service

router = APIRouter(tags=["dlq"])
TenantDep = Annotated[dict[str, Any], Depends(get_current_tenant)]


@router.get("/dlq", response_model=JobListOut)
async def list_dlq(
    tenant: TenantDep,
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> JobListOut:
    docs, next_cursor = await claiming_service.list_dlq(
        str(tenant["_id"]),
        cursor=cursor,
        limit=limit,
    )
    return JobListOut(
        items=[jobs_service.job_to_out(d) for d in docs],
        next_cursor=next_cursor,
    )


@router.post("/dlq/{job_id}/replay", response_model=JobOut)
async def replay_dlq(
    job_id: str,
    tenant: TenantDep,
) -> JobOut:
    doc = await claiming_service.replay_dlq(tenant, job_id)
    return jobs_service.job_to_out(doc)
