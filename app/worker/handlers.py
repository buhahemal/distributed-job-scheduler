"""Built-in job handlers for tests and demos."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable, Coroutine
from typing import Any


class PermanentError(Exception):
    """Handler signals a non-retryable failure."""


Handler = Callable[[dict[str, Any]], Coroutine[Any, Any, Any]]


async def echo_handler(payload: dict[str, Any]) -> Any:
    return payload


async def sleep_handler(payload: dict[str, Any]) -> dict[str, Any]:
    seconds = float(payload.get("seconds", 1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


async def fail_handler(payload: dict[str, Any]) -> None:
    message = str(payload.get("message", "fail handler always fails"))
    if payload.get("permanent"):
        raise PermanentError(message)
    raise RuntimeError(message)


async def flaky_handler(payload: dict[str, Any]) -> dict[str, Any]:
    chance = float(payload.get("fail_chance", 0.5))
    if random.random() < chance:  # noqa: S311 # nosec B311
        raise RuntimeError(f"flaky failure (chance={chance})")
    return {"ok": True, "fail_chance": chance}


HANDLERS: dict[str, Handler] = {
    "echo": echo_handler,
    "sleep": sleep_handler,
    "fail": fail_handler,
    "flaky": flaky_handler,
}


def get_handler(job_type: str) -> Handler:
    if job_type not in HANDLERS:
        raise PermanentError(f"Unknown job type: {job_type}")
    return HANDLERS[job_type]
