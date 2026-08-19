"""Reliable SNAPSHOT_READY Outbox dispatcher for the existing Job pipeline."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Optional

from loguru import logger as log

from src.database import get_ops_database
from src.engine.pipeline import Pipeline, PipelineContext, build_default_pipeline


@dataclass(frozen=True)
class _ClaimedEvent:
    id: int
    snapshot_id: str
    payload: dict[str, Any]
    platform: Optional[str]
    shop_id: Optional[str]
    batch_id: Optional[str]
    received_count: Optional[int]
    actual_checksum: Optional[str]
    snapshot_status: Optional[str]


class OutboxDispatcher:
    """Convert recoverable Outbox rows into one idempotent PostgreSQL Job."""

    def __init__(
        self,
        poll_interval_seconds: float = 1,
        *,
        pipeline: Optional[Pipeline] = None,
    ) -> None:
        self.poll_interval_seconds = poll_interval_seconds
        self.pipeline = pipeline or build_default_pipeline()
        self._stop = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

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

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.dispatch_once()
            except Exception:
                log.exception("Order snapshot Outbox dispatch failed")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.poll_interval_seconds)
            except asyncio.TimeoutError:
                pass

    async def dispatch_once(self) -> bool:
        """Dispatch at most one recoverable event; return whether one was published."""
        event = await self._claim_one()
        if event is None:
            return False
        if event.snapshot_status not in ("READY", "TRIGGERED"):
            raise RuntimeError(f"snapshot {event.snapshot_id} is not ready for dispatch")

        payload = dict(event.payload or {})
        payload.update(
            {
                "snapshot_id": event.snapshot_id,
                "platform": event.platform,
                "shop_id": event.shop_id,
                "batch_id": event.batch_id,
                "row_count": event.received_count,
                "checksum": event.actual_checksum,
            }
        )
        context = PipelineContext(
            trigger_source="kafka",
            trigger_ref=str(event.id),
            idempotency_key=f"order-snapshot:{event.snapshot_id}",
            template_code="order_ingestion_v1",
            input_payload=payload,
        )
        await self.pipeline.run(context)
        if context.resolved_job is None:
            raise RuntimeError(f"Outbox event {event.id} did not resolve a Job")
        completed = await self._complete(event.id, event.snapshot_id, context.resolved_job.id)
        if completed:
            log.info(
                "Published snapshot Outbox event {} -> Job {}",
                event.id,
                context.resolved_job.id,
            )
        return completed

    async def _poll_once(self) -> bool:
        """Compatibility hook for bounded lifecycle tests."""
        return await self.dispatch_once()

    async def _claim_one(self) -> Optional[_ClaimedEvent]:
        async def fetch_event(database, cursor):  # noqa: ARG001
            row = await cursor.fetchone()
            if row is None:
                return None
            return _ClaimedEvent(
                id=row[0],
                snapshot_id=row[1],
                payload=row[2] or {},
                platform=row[3],
                shop_id=row[4],
                batch_id=row[5],
                received_count=row[6],
                actual_checksum=row[7],
                snapshot_status=row[8],
            )

        database = get_ops_database()
        async with database.aio_atomic():
            return await database.aio_execute_sql(
                """
                WITH candidate AS (
                    SELECT event.id
                    FROM outbox_event AS event
                    WHERE event.aggregate_type = 'ORDER_SNAPSHOT'
                      AND event.event_type = 'SNAPSHOT_READY'
                      AND event.status IN ('PENDING', 'PROCESSING')
                      AND EXISTS (
                          SELECT 1
                          FROM order_snapshot AS candidate_snapshot
                          WHERE candidate_snapshot.id = event.aggregate_id
                            AND candidate_snapshot.status IN ('READY', 'TRIGGERED')
                      )
                    ORDER BY event.id
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                ), claimed AS (
                    UPDATE outbox_event AS event
                    SET status = 'PROCESSING', updated_at = NOW()
                    FROM candidate
                    WHERE event.id = candidate.id
                    RETURNING event.id, event.aggregate_id, event.payload
                )
                SELECT claimed.id, claimed.aggregate_id, claimed.payload,
                       snapshot.platform, snapshot.shop_id, snapshot.batch_id,
                       snapshot.received_count, snapshot.actual_checksum, snapshot.status
                FROM claimed
                LEFT JOIN order_snapshot AS snapshot ON snapshot.id = claimed.aggregate_id
                """,
                fetch_results=fetch_event,
            )

    async def _complete(self, event_id: int, snapshot_id: str, job_id: str) -> bool:
        async def fetch_completed(database, cursor):  # noqa: ARG001
            return await cursor.fetchone() is not None

        database = get_ops_database()
        async with database.aio_atomic():
            return await database.aio_execute_sql(
                """
                WITH target AS MATERIALIZED (
                    SELECT event.id, snapshot.id AS snapshot_id
                    FROM outbox_event AS event
                    JOIN order_snapshot AS snapshot ON snapshot.id = event.aggregate_id
                    WHERE event.id = %s
                      AND event.aggregate_id = %s
                      AND event.status = 'PROCESSING'
                      AND snapshot.status IN ('READY', 'TRIGGERED')
                    FOR UPDATE OF event, snapshot
                ), triggered AS (
                    UPDATE order_snapshot AS snapshot
                    SET status = 'TRIGGERED',
                        triggered_job_id = COALESCE(snapshot.triggered_job_id, %s),
                        updated_at = NOW()
                    FROM target
                    WHERE snapshot.id = target.snapshot_id
                    RETURNING snapshot.id
                )
                UPDATE outbox_event AS event
                SET status = 'PUBLISHED', published_at = NOW(), updated_at = NOW()
                FROM target
                JOIN triggered ON triggered.id = target.snapshot_id
                WHERE event.id = target.id
                RETURNING event.id
                """,
                (event_id, snapshot_id, job_id),
                fetch_results=fetch_completed,
            )


__all__ = ["OutboxDispatcher"]
