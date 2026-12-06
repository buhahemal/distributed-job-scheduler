"""Structured JSON logging with request/job context."""

from __future__ import annotations

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

job_id_var: ContextVar[str | None] = ContextVar("job_id", default=None)
tenant_id_var: ContextVar[str | None] = ContextVar("tenant_id", default=None)
worker_id_var: ContextVar[str | None] = ContextVar("worker_id", default=None)
fencing_token_var: ContextVar[int | None] = ContextVar("fencing_token", default=None)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if job_id_var.get() is not None:
            payload["job_id"] = job_id_var.get()
        if tenant_id_var.get() is not None:
            payload["tenant_id"] = tenant_id_var.get()
        if worker_id_var.get() is not None:
            payload["worker_id"] = worker_id_var.get()
        if fencing_token_var.get() is not None:
            payload["fencing_token"] = fencing_token_var.get()
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def setup_logging(level: int = logging.INFO) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)


def bind_context(
    *,
    job_id: str | None = None,
    tenant_id: str | None = None,
    worker_id: str | None = None,
    fencing_token: int | None = None,
) -> None:
    if job_id is not None:
        job_id_var.set(job_id)
    if tenant_id is not None:
        tenant_id_var.set(tenant_id)
    if worker_id is not None:
        worker_id_var.set(worker_id)
    if fencing_token is not None:
        fencing_token_var.set(fencing_token)


def clear_context() -> None:
    job_id_var.set(None)
    tenant_id_var.set(None)
    fencing_token_var.set(None)
