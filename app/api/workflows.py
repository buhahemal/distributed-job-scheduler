"""Workflow endpoints."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends

from app.auth import get_current_tenant
from app.db import get_db
from app.models import WorkflowCreate, WorkflowOut
from app.services import dag as dag_service
from app.services import fairness as fairness_service
from app.services import jobs as jobs_service

router = APIRouter(tags=["workflows"])
TenantDep = Annotated[dict[str, Any], Depends(get_current_tenant)]


@router.post("/workflows", response_model=WorkflowOut, status_code=201)
async def create_workflow(
    body: WorkflowCreate,
    tenant: TenantDep,
) -> WorkflowOut:
    await fairness_service.check_rate_and_concurrency(get_db(), tenant, batch_size=len(body.jobs))
    docs, key_to_id = await dag_service.create_workflow(tenant, body)
    return WorkflowOut(
        jobs=[jobs_service.job_to_out(d) for d in docs],
        key_to_id=key_to_id,
    )
