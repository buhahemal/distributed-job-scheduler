"""Pydantic request/response models."""

from __future__ import annotations

import json
import math
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

MAX_PAYLOAD_BYTES = 64 * 1024
MAX_DELAY_SECONDS = 315_360_000.0  # 10 years


def _validate_payload_dict(value: dict[str, Any]) -> dict[str, Any]:
    try:
        encoded = json.dumps(value, default=str, allow_nan=False).encode("utf-8")
    except ValueError as exc:
        raise ValueError(f"payload must be valid JSON: {exc}") from exc
    if len(encoded) > MAX_PAYLOAD_BYTES:
        raise ValueError(f"payload exceeds {MAX_PAYLOAD_BYTES} bytes")
    return value


def _validate_delay(value: float | None) -> float | None:
    if value is None:
        return None
    if not math.isfinite(value) or value < 0 or value > MAX_DELAY_SECONDS:
        raise ValueError(f"delay_seconds must be finite and between 0 and {MAX_DELAY_SECONDS}")
    return value


def _dedup_deps(value: list[str]) -> list[str]:
    return list(dict.fromkeys(value))


class JobStatus(StrEnum):
    blocked = "blocked"
    pending = "pending"
    running = "running"
    succeeded = "succeeded"
    dead = "dead"
    canceled = "canceled"


class OnParentFailure(StrEnum):
    cancel = "cancel"
    hold = "hold"
    continue_ = "continue"

    @classmethod
    def _missing_(cls, value: object) -> OnParentFailure | None:
        if value == "continue":
            return cls.continue_
        return None


class JobCreate(BaseModel):
    type: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9)
    run_at: datetime | None = None
    delay_seconds: float | None = Field(default=None, ge=0, le=MAX_DELAY_SECONDS)
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout_seconds: int = Field(default=300, ge=1, le=3600)
    depends_on: list[str] = Field(default_factory=list)
    on_parent_failure: Literal["cancel", "hold", "continue"] = "cancel"
    cost: int = Field(default=1, ge=1, le=10)

    @field_validator("payload")
    @classmethod
    def validate_payload_size(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_payload_dict(value)

    @field_validator("delay_seconds")
    @classmethod
    def validate_delay_seconds(cls, value: float | None) -> float | None:
        return _validate_delay(value)

    @field_validator("depends_on")
    @classmethod
    def dedup_depends_on(cls, value: list[str]) -> list[str]:
        return _dedup_deps(value)

    @model_validator(mode="after")
    def validate_run_time(self) -> JobCreate:
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("Provide either run_at or delay_seconds, not both")
        return self


class JobErrorEntry(BaseModel):
    at: datetime
    worker_id: str | None = None
    attempt: int
    message: str


class JobOut(BaseModel):
    id: str
    tenant_id: str
    type: str
    payload: dict[str, Any]
    priority: int
    cost: int
    status: JobStatus
    run_at: datetime
    attempt_count: int
    max_attempts: int
    timeout_seconds: int
    fencing_token: int
    result: Any | None = None
    last_error: str | None = None
    errors: list[JobErrorEntry] = Field(default_factory=list)
    depends_on: list[str] = Field(default_factory=list)
    pending_parent_ids: list[str] = Field(default_factory=list)
    on_parent_failure: str = "cancel"
    canceled_by_parent_id: str | None = None
    cancel_requested: bool = False
    lease_owner: str | None = None
    lease_expires_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    claimed_at: datetime | None = None
    finished_at: datetime | None = None
    parents: list[str] = Field(default_factory=list)
    children: list[str] = Field(default_factory=list)


class JobListOut(BaseModel):
    items: list[JobOut]
    next_cursor: str | None = None


class WorkflowJobSpec(BaseModel):
    key: str = Field(min_length=1, max_length=128)
    type: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9)
    run_at: datetime | None = None
    delay_seconds: float | None = Field(default=None, ge=0, le=MAX_DELAY_SECONDS)
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout_seconds: int = Field(default=300, ge=1, le=3600)
    depends_on: list[str] = Field(default_factory=list)
    on_parent_failure: Literal["cancel", "hold", "continue"] = "cancel"
    cost: int = Field(default=1, ge=1, le=10)

    @field_validator("payload")
    @classmethod
    def validate_payload_size(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_payload_dict(value)

    @field_validator("delay_seconds")
    @classmethod
    def validate_delay_seconds(cls, value: float | None) -> float | None:
        return _validate_delay(value)

    @field_validator("depends_on")
    @classmethod
    def dedup_depends_on(cls, value: list[str]) -> list[str]:
        return _dedup_deps(value)

    @model_validator(mode="after")
    def validate_run_time(self) -> WorkflowJobSpec:
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("Provide either run_at or delay_seconds, not both")
        return self


class WorkflowCreate(BaseModel):
    jobs: list[WorkflowJobSpec] = Field(min_length=1, max_length=500)


class WorkflowOut(BaseModel):
    jobs: list[JobOut]
    key_to_id: dict[str, str]


class ScheduleJobTemplate(BaseModel):
    type: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9)
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout_seconds: int = Field(default=300, ge=1, le=3600)
    cost: int = Field(default=1, ge=1, le=10)

    @field_validator("payload")
    @classmethod
    def validate_payload_size(cls, value: dict[str, Any]) -> dict[str, Any]:
        return _validate_payload_dict(value)


class ScheduleCreate(BaseModel):
    cron: str = Field(min_length=5, max_length=128)
    job_template: ScheduleJobTemplate
    enabled: bool = True


class ScheduleOut(BaseModel):
    id: str
    tenant_id: str
    cron: str
    job_template: ScheduleJobTemplate
    enabled: bool
    next_run_at: datetime
    last_tick_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class StatsOut(BaseModel):
    counts: dict[str, int]


class HealthOut(BaseModel):
    status: str
    database: str
    db_time: str | None = None


class MetricsOut(BaseModel):
    queue_depth_by_tenant: dict[str, int]
    claim_rate: float
    retry_count: int
    lease_expiries: int
    avg_wait_seconds: float | None = None


class AuditEventOut(BaseModel):
    id: str
    tenant_id: str
    action: str
    job_id: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


class AuditListOut(BaseModel):
    items: list[AuditEventOut]
    next_cursor: str | None = None
