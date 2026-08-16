"""Five-second cache for immutable WorkflowTemplate snapshots."""

from __future__ import annotations

import asyncio
import copy
import time
from dataclasses import asdict, dataclass
from typing import Any, Awaitable, Callable, Optional

from src.engine import dao


@dataclass(frozen=True)
class TemplateSnapshot:
    code: str
    version: int
    business: str
    nodes: list[dict[str, Any]]
    edges: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class TemplateCache:
    """Cache active templates while returning an isolated snapshot per caller."""

    def __init__(
        self,
        ttl_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
        loader: Callable[[str], Awaitable[Any]] = dao.get_active_template,
    ) -> None:
        self.ttl_seconds = ttl_seconds
        self.clock = clock
        self.loader = loader
        self._active_entries: dict[str, tuple[float, TemplateSnapshot]] = {}
        self._legacy_entries: dict[tuple[str, int], tuple[float, TemplateSnapshot]] = {}
        self._inflight: dict[str, asyncio.Task[Optional[TemplateSnapshot]]] = {}

    async def get_active(self, code: str) -> Optional[TemplateSnapshot]:
        entry = self._active_entries.get(code)
        if entry is not None and entry[0] > self.clock():
            return copy.deepcopy(entry[1])

        snapshot = await self._load_snapshot(code)
        if snapshot is None:
            return None
        self._active_entries[code] = (self.clock() + self.ttl_seconds, snapshot)
        return copy.deepcopy(snapshot)

    async def get_legacy(self, code: str, version: int) -> Optional[TemplateSnapshot]:
        key = (code, version)
        entry = self._legacy_entries.get(key)
        if entry is not None and entry[0] > self.clock():
            return copy.deepcopy(entry[1])

        snapshot = await self._load_snapshot(code)
        if snapshot is None or snapshot.version != version:
            return None
        expires_at = self.clock() + self.ttl_seconds
        self._active_entries[code] = (expires_at, snapshot)
        self._legacy_entries[key] = (expires_at, snapshot)
        return copy.deepcopy(snapshot)

    async def _load_snapshot(self, code: str) -> Optional[TemplateSnapshot]:
        task = self._inflight.get(code)
        if task is None:
            task = asyncio.create_task(self._fetch_snapshot(code))
            self._inflight[code] = task
        try:
            return await asyncio.shield(task)
        finally:
            if self._inflight.get(code) is task and task.done():
                self._inflight.pop(code, None)

    async def _fetch_snapshot(self, code: str) -> Optional[TemplateSnapshot]:
        template = await self.loader(code)
        if template is None:
            return None
        return TemplateSnapshot(
            code=template.code,
            version=template.version,
            business=template.business,
            nodes=copy.deepcopy(template.nodes),
            edges=copy.deepcopy(template.edges),
        )
