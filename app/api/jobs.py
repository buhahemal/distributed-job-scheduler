"""Job endpoints."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Query

from app.auth import get_current_tenant
from app.db import get_db
from app.errors import AppError
from app.models import JobCreate, JobListOut, JobOut, JobStatus
from app.services import fairness as fairness_service
from app.services import jobs as jobs_service

router = APIRouter(tags=["jobs"])
TenantDep = Annotated[dict[str, Any], Depends(get_current_tenant)]


@router.post("/jobs", response_model=JobOut, status_code=201)
async def create_job(
    body: JobCreate,
    tenant: TenantDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> JobOut:
    normalized_key: str | None = None
    if idempotency_key is not None:
        normalized_key = idempotency_key.strip()
        if not normalized_key or len(normalized_key) > 256:
            raise AppError(
                422,
                "invalid_idempotency_key",
                "Idempotency-Key must be 1..256 non-whitespace characters",
            )
    # Return an existing idempotent job before rate/concurrency gates so a client
    # retry after a network timeout never receives 429 for an already-created job.
    if normalized_key:
        existing = await jobs_service.find_by_idempotency_key(str(tenant["_id"]), normalized_key)
        if existing is not None:
            return jobs_service.job_to_out(existing)
    await fairness_service.check_rate_and_concurrency(get_db(), tenant)
    doc = await jobs_service.create_job(tenant, body, idempotency_key=normalized_key)
    return jobs_service.job_to_out(doc)


@router.get("/jobs/{job_id}", response_model=JobOut)
async def get_job(
    job_id: str,
    tenant: TenantDep,
) -> JobOut:
    tenant_id = str(tenant["_id"])
    doc = await jobs_service.get_job_for_tenant(tenant_id, job_id)
    children = await jobs_service.get_children_ids(tenant_id, job_id)
    return jobs_service.job_to_out(doc, children=children)


@router.get("/jobs", response_model=JobListOut)
async def list_jobs(
    tenant: TenantDep,
    status: Annotated[JobStatus | None, Query()] = None,
    type: Annotated[str | None, Query(alias="type")] = None,
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> JobListOut:
    docs, next_cursor = await jobs_service.list_jobs(
        str(tenant["_id"]),
        status=status.value if status is not None else None,
        type_=type,
        cursor=cursor,
        limit=limit,
    )
    return JobListOut(
        items=[jobs_service.job_to_out(d) for d in docs],
        next_cursor=next_cursor,
    )


@router.post("/jobs/{job_id}/cancel", response_model=JobOut)
async def cancel_job(
    job_id: str,
    tenant: TenantDep,
) -> JobOut:
    doc = await jobs_service.cancel_job(tenant, job_id)
    return jobs_service.job_to_out(doc)
