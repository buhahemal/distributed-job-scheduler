"""FastAPI application entrypoint."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from app.api import dlq, jobs, ops, schedules, workflows
from app.config import get_settings
from app.db import connect, disconnect
from app.errors import http_exception_handler, validation_exception_handler
from app.logging_utils import clear_context, setup_logging


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    setup_logging()
    settings = get_settings()
    await connect(settings)
    yield
    await disconnect()


app = FastAPI(title="Distributed Job Scheduler", version="0.1.0", lifespan=lifespan)
app.add_exception_handler(StarletteHTTPException, http_exception_handler)
app.add_exception_handler(RequestValidationError, validation_exception_handler)


@app.middleware("http")
async def _clear_log_context_middleware(
    request: Request, call_next: RequestResponseEndpoint
) -> Response:
    try:
        return await call_next(request)
    finally:
        clear_context()


app.include_router(jobs.router)
app.include_router(workflows.router)
app.include_router(schedules.router)
app.include_router(dlq.router)
app.include_router(ops.router)
