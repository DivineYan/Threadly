"""Time-bounded ownership guard for one running Job."""

from __future__ import annotations

import asyncio

from loguru import logger as log

from src.engine import dao


class JobLeaseLost(RuntimeError):
    pass


class JobLeaseGuard:
    def __init__(
        self,
        *,
        job_id: str,
        worker_id: str,
        lease_seconds: float,
        heartbeat_interval_seconds: float,
    ) -> None:
        self.job_id = job_id
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.ownership_lost = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._local_deadline = 0.0

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._local_deadline = loop.time() + self.lease_seconds
        self._task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        self._task = None

    def assert_owned(self) -> None:
        if self.ownership_lost.is_set():
            raise JobLeaseLost(f"job {self.job_id} lease ownership lost")

    async def _heartbeat_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(self.heartbeat_interval_seconds)
            try:
                renewed = await dao.renew_job_lease(
                    self.job_id,
                    self.worker_id,
                    self.lease_seconds,
                )
            except Exception as error:
                log.warning("Job {} heartbeat failed: {}", self.job_id, error)
                if loop.time() >= self._local_deadline:
                    self.ownership_lost.set()
                    return
                continue
            if not renewed:
                self.ownership_lost.set()
                return
            self._local_deadline = loop.time() + self.lease_seconds


__all__ = ["JobLeaseGuard", "JobLeaseLost"]
