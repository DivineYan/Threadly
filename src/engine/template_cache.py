"""Five-second cache for immutable WorkflowTemplate snapshots."""

from __future__ import annotations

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
        self._entries: dict[str, tuple[float, TemplateSnapshot]] = {}

    async def get_active(self, code: str) -> Optional[TemplateSnapshot]:
        entry = self._entries.get(code)
        if entry is not None and entry[0] > self.clock():
            return copy.deepcopy(entry[1])

        template = await self.loader(code)
        if template is None:
            return None
        snapshot = TemplateSnapshot(
            code=template.code,
            version=template.version,
            business=template.business,
            nodes=copy.deepcopy(template.nodes),
            edges=copy.deepcopy(template.edges),
        )
        self._entries[code] = (self.clock() + self.ttl_seconds, snapshot)
        return copy.deepcopy(snapshot)

    async def get_legacy(self, code: str, version: int) -> Optional[TemplateSnapshot]:
        snapshot = await self.get_active(code)
        if snapshot is None or snapshot.version != version:
            return None
        return snapshot
