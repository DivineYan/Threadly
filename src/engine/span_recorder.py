"""SpanRecorder: 轨迹写入(G3), fire-and-forget.

写入不阻塞主流程: asyncio.create_task 甩后台, 失败仅 warn 不影响 Job.
每个 span open/close 记起止/状态/duration/node_snapshot/iteration.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Optional

from loguru import logger as log

from src.engine import dao


class SpanRecorder:
    """单 Job 的 span 记录器."""

    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        self._open: dict[str, datetime] = {}

    async def open(
        self,
        *,
        name: str,
        kind: str,
        parent_span_id: Optional[str],
        node_instance_id: Optional[str] = None,
        iteration: Optional[int] = None,
    ) -> str:
        now = datetime.now(timezone.utc)
        span_id = await dao.write_span(
            run_id=self.run_id, parent_span_id=parent_span_id,
            name=name, kind=kind, status="ok",
            node_instance_id=node_instance_id,
            started_at=now, iteration=iteration,
        )
        self._open[span_id] = now
        return span_id

    async def close(
        self,
        span_id: Optional[str],
        status: str = "ok",
        *,
        node_snapshot: Optional[dict[str, Any]] = None,
        iteration: Optional[int] = None,
        error: Optional[str] = None,
        duration_ms: Optional[int] = None,
    ) -> None:
        if span_id is None:
            return
        start = self._open.pop(span_id, None)
        finished = datetime.now(timezone.utc)
        if duration_ms is None and start:
            duration_ms = int((finished - start).total_seconds() * 1000)
        # fire-and-forget: 放后台, 不阻塞主流程
        asyncio.create_task(
            _close_span(span_id, status, finished, duration_ms, node_snapshot, iteration, error)
        )


async def _close_span(
    span_id: str,
    status: str,
    finished: datetime,
    duration_ms: Optional[int],
    snapshot: Optional[dict[str, Any]],
    iteration: Optional[int],
    error: Optional[str],
) -> None:
    """后台更新 span 终态. 失败仅 warn."""
    try:
        from src.database.models import Span
        q = Span.update(
            status=status, finished_at=finished,
            duration_ms=duration_ms, node_snapshot=snapshot,
            iteration=iteration, error=error,
        ).where(Span.id == span_id)
        await q.aio_execute()
    except Exception as e:
        log.warning("span close 后台写入失败 span={}: {}", span_id, e)


__all__ = ["SpanRecorder"]
