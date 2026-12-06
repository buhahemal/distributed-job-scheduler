"""Shared test helpers: auth, wait_for, subprocess workers, latency stats."""

from __future__ import annotations

import asyncio
import os
import resource
import signal
import statistics
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any


def auth(headers: dict[str, str] | None, api_key: str) -> dict[str, str]:
    h = dict(headers or {})
    h["X-API-Key"] = api_key
    return h


async def wait_for(
    predicate: Callable[[], Awaitable[Any]],
    *,
    timeout: float = 5.0,
    interval: float = 0.05,
) -> Any:
    deadline = asyncio.get_running_loop().time() + timeout
    last = None
    while asyncio.get_running_loop().time() < deadline:
        last = await predicate()
        if last:
            return last
        await asyncio.sleep(interval)
    raise AssertionError(f"Condition not met within {timeout}s; last={last!r}")


@dataclass
class LatencyStats:
    samples_ms: list[float] = field(default_factory=list)

    def record(self, started: float) -> None:
        self.samples_ms.append((time.perf_counter() - started) * 1000.0)

    def percentile(self, p: float) -> float:
        if not self.samples_ms:
            return 0.0
        ordered = sorted(self.samples_ms)
        if len(ordered) == 1:
            return ordered[0]
        idx = min(len(ordered) - 1, max(0, round((p / 100.0) * (len(ordered) - 1))))
        return ordered[idx]

    def summary(self) -> dict[str, float]:
        if not self.samples_ms:
            return {"count": 0, "avg_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0}
        return {
            "count": float(len(self.samples_ms)),
            "avg_ms": float(statistics.fmean(self.samples_ms)),
            "p50_ms": self.percentile(50),
            "p95_ms": self.percentile(95),
            "p99_ms": self.percentile(99),
        }


def rss_mb() -> float:
    """Current process RSS in megabytes (best-effort, platform dependent)."""
    usage = resource.getrusage(resource.RUSAGE_SELF)
    # macOS reports ru_maxrss in bytes; Linux in kilobytes.
    if sys.platform == "darwin":
        return usage.ru_maxrss / (1024 * 1024)
    return usage.ru_maxrss / 1024


async def start_worker_subprocess(
    worker_id: str,
    *,
    extra_env: dict[str, str] | None = None,
) -> asyncio.subprocess.Process:
    """Launch an independent worker process against the current test MongoDB."""
    env = os.environ.copy()
    env["WORKER_ID"] = worker_id
    env.setdefault("LEASE_SECONDS", os.environ.get("LEASE_SECONDS", "0.3"))
    env.setdefault("HEARTBEAT_SECONDS", os.environ.get("HEARTBEAT_SECONDS", "0.1"))
    env.setdefault("POLL_MIN_MS", "10")
    env.setdefault("POLL_MAX_MS", "30")
    env["MONGO_URI"] = os.environ["MONGO_URI"]
    env["MONGO_DB"] = os.environ["MONGO_DB"]
    if extra_env:
        env.update(extra_env)
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.worker.runner",
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )


async def stop_worker(
    proc: asyncio.subprocess.Process,
    *,
    sig: signal.Signals = signal.SIGTERM,
    wait_timeout: float = 5.0,
) -> int:
    if proc.returncode is not None:
        return proc.returncode
    proc.send_signal(sig)
    try:
        return await asyncio.wait_for(proc.wait(), timeout=wait_timeout)
    except TimeoutError:
        proc.kill()
        return await proc.wait()
