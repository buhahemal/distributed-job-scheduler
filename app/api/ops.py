"""Health, stats, metrics, audit endpoints."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query

from app.auth import get_current_tenant
from app.db import get_db, health_check
from app.models import AuditEventOut, AuditListOut, HealthOut, MetricsOut, StatsOut
from app.services import audit as audit_service
from app.services import jobs as jobs_service
from app.services import metrics as metrics_service

router = APIRouter(tags=["ops"])
TenantDep = Annotated[dict[str, Any], Depends(get_current_tenant)]


@router.get("/health", response_model=HealthOut)
async def health() -> HealthOut:
    data = await health_check()
    return HealthOut(**data)


@router.get("/stats", response_model=StatsOut)
async def stats(tenant: TenantDep) -> StatsOut:
    counts = await jobs_service.get_stats(str(tenant["_id"]))
    return StatsOut(counts=counts)


@router.get("/metrics", response_model=MetricsOut)
async def metrics(tenant: TenantDep) -> MetricsOut:
    # Auth required; metrics are global operational view for operators using any valid key.
    _ = tenant
    data = await metrics_service.collect_metrics(get_db())
    return MetricsOut(**data)


@router.get("/audit", response_model=AuditListOut)
async def audit(
    tenant: TenantDep,
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> AuditListOut:
    docs, next_cursor = await audit_service.list_events(
        get_db(),
        str(tenant["_id"]),
        cursor=cursor,
        limit=limit,
    )
    items = [
        AuditEventOut(
            id=str(d["_id"]),
            tenant_id=str(d["tenant_id"]),
            action=d["action"],
            job_id=d.get("job_id"),
            details=d.get("details") or {},
            created_at=d["created_at"],
        )
        for d in docs
    ]
    return AuditListOut(items=items, next_cursor=next_cursor)
