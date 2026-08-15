"""Periodic recovery loop for expired Job leases."""

from __future__ import annotations

import asyncio

from loguru import logger as log

from src.engine import dao


class JobReaper:
    def __init__(self, *, poll_interval_seconds: int, max_attempts: int) -> None:
        self.poll_interval_seconds = poll_interval_seconds
        self.max_attempts = max_attempts
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                result = await dao.recover_expired_jobs(self.max_attempts)
                if result.requeued or result.failed:
                    log.warning(
                        "Recovered expired jobs: requeued={}, failed={}, nodes={}",
                        result.requeued,
                        result.failed,
                        result.reset_nodes,
                    )
            except Exception:
                log.exception("Job lease reaper failed")
            await asyncio.sleep(self.poll_interval_seconds)


__all__ = ["JobReaper"]
