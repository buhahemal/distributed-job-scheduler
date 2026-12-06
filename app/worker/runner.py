"""Standalone worker process loop."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import signal
import time
from typing import Any

from pymongo.errors import PyMongoError

from app.config import get_settings
from app.db import connect, disconnect
from app.logging_utils import bind_context, clear_context, setup_logging
from app.services import claiming as claiming_service
from app.services import schedules as schedules_service
from app.worker.handlers import PermanentError, get_handler

logger = logging.getLogger(__name__)


class Worker:
    def __init__(self) -> None:
        self.settings = get_settings()
        self.worker_id = self.settings.worker_id
        self._stopping = False
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        logger.info("SIGTERM received; draining")
        self._stopping = True
        self._stop_event.set()

    async def run(self) -> None:
        bind_context(worker_id=self.worker_id)
        logger.info("Worker started")
        while not self._stopping:
            try:
                await schedules_service.process_due_schedules(self.worker_id)
                job = await claiming_service.claim_next_job(self.worker_id)
                if job is None:
                    # Non-cryptographic poll jitter; wake immediately on SIGTERM.
                    delay = random.uniform(  # noqa: S311 # nosec B311
                        self.settings.poll_min_ms / 1000.0,
                        self.settings.poll_max_ms / 1000.0,
                    )
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    continue
                await self._execute_job(job)
            except Exception:
                logger.exception("Worker loop error")
                await asyncio.sleep(0.5)
            finally:
                clear_context()
                bind_context(worker_id=self.worker_id)

        logger.info("Worker stopped")

    async def _execute_job(self, job: dict[str, Any]) -> None:
        job_id = str(job["_id"])
        token = int(job["fencing_token"])
        bind_context(
            job_id=job_id,
            tenant_id=str(job["tenant_id"]),
            worker_id=self.worker_id,
            fencing_token=token,
        )
        logger.info("Executing job type=%s attempt=%s", job["type"], job["attempt_count"])

        stop_heartbeat = asyncio.Event()
        lease_lost = asyncio.Event()
        started = time.monotonic()
        timeout = float(job.get("timeout_seconds") or self.settings.default_timeout_seconds)
        deadline = started + timeout

        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(job_id, token, stop_heartbeat, lease_lost, deadline)
        )
        handler_task: asyncio.Task[Any] | None = None

        try:
            handler = get_handler(job["type"])
            handler_task = asyncio.create_task(handler(job.get("payload") or {}))
            lease_lost_task = asyncio.create_task(lease_lost.wait())
            remaining = max(0.0, deadline - time.monotonic())

            done, _ = await asyncio.wait(
                {handler_task, lease_lost_task},
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not lease_lost_task.done():
                lease_lost_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await lease_lost_task

            if lease_lost.is_set():
                if not handler_task.done():
                    handler_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await handler_task
                logger.warning("Lost lease or canceled; discarding work")
                return

            if handler_task not in done or time.monotonic() > deadline:
                stop_heartbeat.set()
                if not handler_task.done():
                    handler_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await handler_task
                try:
                    await claiming_service.complete_failure(
                        job_id,
                        token,
                        self.worker_id,
                        f"Job exceeded timeout_seconds={timeout}",
                        permanent=False,
                    )
                except claiming_service.LeaseLostError:
                    logger.warning("Lost lease while recording timeout failure")
                return

            # Handler completed successfully — catch handler-path errors separately
            # from persistence failures so we never misclassify an ambiguous write.
            try:
                result = handler_task.result()
            except asyncio.CancelledError:
                raise
            except claiming_service.LeaseLostError:
                logger.warning("Lost lease; discarding result")
                return
            except PermanentError as exc:
                try:
                    await claiming_service.complete_failure(
                        job_id,
                        token,
                        self.worker_id,
                        str(exc) or "PermanentError",
                        permanent=True,
                    )
                except claiming_service.LeaseLostError:
                    logger.warning("Lost lease while recording permanent failure")
                return
            except TimeoutError as exc:
                try:
                    await claiming_service.complete_failure(
                        job_id,
                        token,
                        self.worker_id,
                        str(exc) or f"Job exceeded timeout_seconds={timeout}",
                        permanent=False,
                    )
                except claiming_service.LeaseLostError:
                    logger.warning("Lost lease while recording timeout failure")
                return
            except Exception as exc:  # noqa: BLE001
                try:
                    await claiming_service.complete_failure(
                        job_id,
                        token,
                        self.worker_id,
                        str(exc) or type(exc).__name__,
                        permanent=False,
                    )
                except claiming_service.LeaseLostError:
                    logger.warning("Lost lease while recording failure")
                return

            try:
                await claiming_service.complete_success(job_id, token, self.worker_id, result)
                logger.info("Job succeeded")
            except claiming_service.LeaseLostError:
                logger.warning("Lost lease; discarding result")
            except PyMongoError:
                # Ambiguous persistence: write may have committed before the response
                # was lost. Do not call complete_failure; let lease expiry recover.
                logger.exception(
                    "Ambiguous success persistence for job %s; leaving lease to expire",
                    job_id,
                )
                stop_heartbeat.set()
        except asyncio.CancelledError:
            stop_heartbeat.set()
            if handler_task is not None and not handler_task.done():
                handler_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await handler_task
            with contextlib.suppress(Exception):
                await claiming_service.release_lease_clean(job_id, token, self.worker_id)
            raise
        finally:
            stop_heartbeat.set()
            await heartbeat_task

    async def _heartbeat_loop(
        self,
        job_id: str,
        token: int,
        stop_event: asyncio.Event,
        lease_lost: asyncio.Event,
        deadline: float,
    ) -> None:
        interval = self.settings.heartbeat_seconds
        while not stop_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            wait_for_s = min(interval, remaining)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=wait_for_s)
            except TimeoutError:
                if time.monotonic() >= deadline:
                    return
                try:
                    await claiming_service.heartbeat(
                        job_id, token, self.worker_id, settings=self.settings
                    )
                except claiming_service.LeaseLostError:
                    logger.warning("Heartbeat lost lease")
                    lease_lost.set()
                    stop_event.set()
                    return
                except PyMongoError:
                    # Transient DB / network error — keep retrying until stop or deadline.
                    logger.warning(
                        "Transient heartbeat error for job %s; will retry",
                        job_id,
                        exc_info=True,
                    )
            else:
                return


async def _amain() -> None:
    setup_logging()
    settings = get_settings()
    await connect(settings)
    worker = Worker()
    loop = asyncio.get_running_loop()

    def _handle_sigterm() -> None:
        worker.request_stop()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_sigterm)
        except NotImplementedError:
            signal.signal(sig, lambda *_: worker.request_stop())

    try:
        await worker.run()
    finally:
        await disconnect()


def main() -> None:
    asyncio.run(_amain())


if __name__ == "__main__":
    main()
