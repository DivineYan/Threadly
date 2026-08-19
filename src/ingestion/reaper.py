"""Periodic expiry of incomplete order snapshots."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from loguru import logger as log

from src.ingestion.service import expire_incomplete_snapshots


class SnapshotReaper:
    """Expire ``RECEIVING`` snapshots after their configured deadline."""

    def __init__(self, *, poll_interval_seconds: float) -> None:
        self.poll_interval_seconds = poll_interval_seconds
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is not None:
            return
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

    async def reap_once(self, now: datetime | None = None) -> int:
        """Expire snapshots once and return the number of state transitions."""
        expired = await expire_incomplete_snapshots(now or datetime.now(timezone.utc))
        if expired:
            log.bind(snapshot_state="EXPIRED", expired_count=expired).warning(
                "Order snapshot state changed"
            )
        return expired

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.reap_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Order snapshot expiry reaper failed")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.poll_interval_seconds)
            except asyncio.TimeoutError:
                pass


__all__ = ["SnapshotReaper"]
