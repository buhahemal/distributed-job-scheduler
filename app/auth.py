"""API key hashing and FastAPI tenant dependency."""

from __future__ import annotations

import hashlib
from typing import Annotated, Any

from fastapi import Header, Request

from app.db import get_db
from app.errors import AppError
from app.logging_utils import bind_context


def hash_api_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


async def get_current_tenant(
    request: Request,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> dict[str, Any]:
    if not x_api_key:
        raise AppError(401, "unauthorized", "Missing X-API-Key header")
    db = get_db()
    tenant = await db.tenants.find_one({"api_key_hash": hash_api_key(x_api_key)})
    if tenant is None:
        raise AppError(401, "unauthorized", "Invalid API key")
    request.state.tenant = tenant
    bind_context(tenant_id=str(tenant["_id"]))
    return tenant
