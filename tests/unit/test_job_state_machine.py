"""Unit: job status enum, validation bounds, cursor encode/decode."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from app.errors import AppError
from app.models import (
    MAX_DELAY_SECONDS,
    MAX_PAYLOAD_BYTES,
    JobCreate,
    JobStatus,
    ScheduleCreate,
    ScheduleJobTemplate,
    WorkflowJobSpec,
)
from app.services.jobs import decode_cursor, encode_cursor


def test_job_status_values() -> None:
    assert set(JobStatus) == {
        JobStatus.blocked,
        JobStatus.pending,
        JobStatus.running,
        JobStatus.succeeded,
        JobStatus.dead,
        JobStatus.canceled,
    }
    assert JobStatus.pending.value == "pending"


def test_job_create_payload_and_delay_bounds() -> None:
    ok = JobCreate(type="echo", payload={"a": 1}, delay_seconds=1.5)
    assert ok.delay_seconds == 1.5

    with pytest.raises(ValidationError):
        JobCreate(type="echo", payload={"data": "x" * (MAX_PAYLOAD_BYTES + 1)})

    with pytest.raises(ValidationError):
        JobCreate(type="echo", payload={}, delay_seconds=MAX_DELAY_SECONDS + 1)

    with pytest.raises(ValidationError):
        JobCreate(type="echo", payload={}, delay_seconds=float("nan"))

    with pytest.raises(ValidationError):
        JobCreate(
            type="echo",
            payload={},
            run_at=datetime.now(UTC),
            delay_seconds=1,
        )


def test_workflow_and_schedule_validation() -> None:
    spec = WorkflowJobSpec(key="a", type="echo", depends_on=["b", "b", "c"])
    assert spec.depends_on == ["b", "c"]

    with pytest.raises(ValidationError):
        ScheduleCreate(
            cron="* * * * *",
            job_template=ScheduleJobTemplate(
                type="echo",
                payload={"data": "x" * (MAX_PAYLOAD_BYTES + 1)},
            ),
        )


def test_cursor_roundtrip_and_rejects_operator_injection() -> None:
    now = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    cursor = encode_cursor(now, "job-1")
    decoded_ts, decoded_id = decode_cursor(cursor)
    assert decoded_id == "job-1"
    assert decoded_ts == now

    import base64
    import json

    malicious = base64.urlsafe_b64encode(
        json.dumps({"c": now.isoformat(), "i": {"$gt": ""}}).encode()
    ).decode()
    with pytest.raises(AppError) as exc:
        decode_cursor(malicious)
    assert exc.value.status_code == 422
