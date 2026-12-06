"""Schedule endpoints."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends

from app.auth import get_current_tenant
from app.models import ScheduleCreate, ScheduleOut
from app.services import schedules as schedules_service

router = APIRouter(tags=["schedules"])
TenantDep = Annotated[dict[str, Any], Depends(get_current_tenant)]


@router.post("/schedules", response_model=ScheduleOut, status_code=201)
async def create_schedule(
    body: ScheduleCreate,
    tenant: TenantDep,
) -> ScheduleOut:
    doc = await schedules_service.create_schedule(tenant, body)
    return schedules_service.schedule_to_out(doc)


@router.get("/schedules", response_model=list[ScheduleOut])
async def list_schedules(
    tenant: TenantDep,
) -> list[ScheduleOut]:
    docs = await schedules_service.list_schedules(str(tenant["_id"]))
    return [schedules_service.schedule_to_out(d) for d in docs]


@router.delete("/schedules/{schedule_id}", status_code=204)
async def delete_schedule(
    schedule_id: str,
    tenant: TenantDep,
) -> None:
    await schedules_service.delete_schedule(str(tenant["_id"]), schedule_id)
