"""Five-second L1 cache for immutable WorkflowTemplate snapshots.

M6: L1 外套 Redis L2. 读取链 L1 → L2 → PG → 回填.
- workflow:active:{code}       短 TTL(30s) + 发版删 key + Pub/Sub 清 L1
- workflow:{code}:{version}    长 TTL(24h, 内容不可变, 无需失效)
Redis 不可用时 L2 miss, 直回源 PG(降级).
Job 入队已绑 template_version 且 extra.workflow_snapshot 优先(见 JobManager._resolve_template),
执行中 Job 不受 active 切换影响.
"""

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
        legacy_loader: Optional[Callable[[str, int], Awaitable[Any]]] = None,
        l2: Optional[Any] = None,
        active_ttl_seconds: int = 30,
        version_ttl_seconds: int = 86400,
    ) -> None:
        self.ttl_seconds = ttl_seconds
        self.clock = clock
        self.loader = loader
        # M6: 按 version 取不可变快照(默认 dao.get_template_by_version); 测试可注入
        self.legacy_loader = legacy_loader or dao.get_template_by_version
        self._l2 = l2  # RedisCache 实例, None=测试不接 L2
        self._active_ttl = active_ttl_seconds
        self._version_ttl = version_ttl_seconds
        self._active_entries: dict[str, tuple[float, TemplateSnapshot]] = {}
        self._legacy_entries: dict[tuple[str, int], tuple[float, TemplateSnapshot]] = {}
        self._inflight: dict[str, asyncio.Task[Optional[TemplateSnapshot]]] = {}

    async def get_active(self, code: str) -> Optional[TemplateSnapshot]:
        # L1
        entry = self._active_entries.get(code)
        if entry is not None and entry[0] > self.clock():
            return copy.deepcopy(entry[1])
        # L2
        snap = await self._l2_get(f"workflow:active:{code}")
        if snap is None:
            # PG
            snap = await self._load_snapshot(code)
            if snap is None:
                return None
            await self._l2_set(f"workflow:active:{code}", snap, self._active_ttl)
        # 回填 L1
        self._active_entries[code] = (self.clock() + self.ttl_seconds, snap)
        return copy.deepcopy(snap)

    async def get_legacy(self, code: str, version: int) -> Optional[TemplateSnapshot]:
        key = (code, version)
        # L1
        entry = self._legacy_entries.get(key)
        if entry is not None and entry[0] > self.clock():
            return copy.deepcopy(entry[1])
        # L2(版本内容不可变, 长 TTL)
        l2_key = f"workflow:{code}:{version}"
        snap = await self._l2_get(l2_key)
        if snap is None:
            # PG: 按 code+version 取(不退回 active 比对)
            snap = await self._load_legacy_snapshot(code, version)
            if snap is None:
                return None
            await self._l2_set(l2_key, snap, self._version_ttl)
        expires_at = self.clock() + self.ttl_seconds
        self._legacy_entries[key] = (expires_at, snap)
        return copy.deepcopy(snap)

    def invalidate(self, code: str) -> None:
        """Pub/Sub 收到 cfg:workflow:{code} 时清本地 L1(该 code 全版本 + active)."""
        self._active_entries.pop(code, None)
        keys = [k for k in self._legacy_entries if k[0] == code]
        for k in keys:
            self._legacy_entries.pop(k, None)

    # ---- L2 读写(降级: _l2 为 None 或 Redis 挂 → 视同 miss) ----

    async def _l2_get(self, key: str) -> Optional[TemplateSnapshot]:
        if self._l2 is None:
            return None
        data = await self._l2.get_json(key)
        if data is None:
            return None
        return TemplateSnapshot(
            code=data["code"], version=data["version"], business=data["business"],
            nodes=copy.deepcopy(data["nodes"]), edges=copy.deepcopy(data["edges"]),
        )

    async def _l2_set(self, key: str, snap: TemplateSnapshot, ttl: int) -> None:
        if self._l2 is None:
            return
        await self._l2.set_json(key, snap.to_dict(), ttl)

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

    async def _load_legacy_snapshot(
        self, code: str, version: int
    ) -> Optional[TemplateSnapshot]:
        """按 code+version 取不可变快照(M6). 直查 PG, 经 L2 缓存."""
        tpl = await self.legacy_loader(code, version)
        if tpl is None:
            return None
        return TemplateSnapshot(
            code=tpl.code, version=tpl.version, business=tpl.business,
            nodes=copy.deepcopy(tpl.nodes), edges=copy.deepcopy(tpl.edges),
        )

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

