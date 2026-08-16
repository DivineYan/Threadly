"""Five-second cache for Leaf static configuration with live safety controls."""

from __future__ import annotations

import copy
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable

from src.database.models import LeafRegistration


@dataclass(frozen=True)
class LeafStaticConfig:
    code: str
    kind: str
    base_url: str
    auth_config: dict[str, Any] | None
    timeout_ms: int
    retry: int
    fallback_leaf_code: str | None
    meta: dict[str, Any] | None
    updated_at: datetime


async def load_leaf_static(code: str) -> LeafRegistration | None:
    return await LeafRegistration.aio_get_or_none(LeafRegistration.code == code)


async def load_leaf_control(code: str) -> tuple[bool, datetime] | None:
    registrations = await (
        LeafRegistration
        .select(
            LeafRegistration.code,
            LeafRegistration.enabled,
            LeafRegistration.updated_at,
        )
        .where(LeafRegistration.code == code)
        .limit(1)
        .aio_execute()
    )
    if not registrations:
        return None
    registration = registrations[0]
    return registration.enabled, registration.updated_at


class LeafConfigCache:
    def __init__(
        self,
        *,
        ttl_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
        static_loader: Callable[[str], Awaitable[Any]] = load_leaf_static,
        control_loader: Callable[[str], Awaitable[tuple[bool, datetime] | None]] = load_leaf_control,
    ) -> None:
        self.ttl_seconds = ttl_seconds
        self.clock = clock
        self.static_loader = static_loader
        self.control_loader = control_loader
        self._entries: dict[str, tuple[float, LeafStaticConfig]] = {}

    async def get(self, code: str) -> LeafStaticConfig | None:
        try:
            control = await self.control_loader(code)
        except Exception as exc:
            # Local import keeps the cache independent from the client module at import time.
            from src.leaf.client import LeafCallError

            raise LeafCallError(f"叶子 {code} 控制配置读取失败") from exc

        if control is None:
            return None
        enabled, updated_at = control
        if not enabled:
            return None

        now = self.clock()
        cached = self._entries.get(code)
        if cached is not None:
            expires_at, config = cached
            if now < expires_at and config.updated_at == updated_at:
                return _copy_config(config)

        try:
            registration = await self.static_loader(code)
        except Exception as exc:
            if cached is not None and now < cached[0]:
                return _copy_config(cached[1])
            from src.leaf.client import LeafCallError

            raise LeafCallError(f"叶子 {code} 静态配置读取失败") from exc
        if registration is None:
            return None

        config = _to_static_config(registration)
        self._entries[code] = (now + self.ttl_seconds, config)
        return _copy_config(config)


def _to_static_config(registration: Any) -> LeafStaticConfig:
    if isinstance(registration, LeafStaticConfig):
        return _copy_config(registration)
    return LeafStaticConfig(
        code=registration.code,
        kind=registration.kind,
        base_url=registration.base_url,
        auth_config=copy.deepcopy(registration.auth_config),
        timeout_ms=registration.timeout_ms,
        retry=registration.retry,
        fallback_leaf_code=registration.fallback_leaf_code,
        meta=copy.deepcopy(registration.meta),
        updated_at=registration.updated_at,
    )


def _copy_config(config: LeafStaticConfig) -> LeafStaticConfig:
    return LeafStaticConfig(
        code=config.code,
        kind=config.kind,
        base_url=config.base_url,
        auth_config=copy.deepcopy(config.auth_config),
        timeout_ms=config.timeout_ms,
        retry=config.retry,
        fallback_leaf_code=config.fallback_leaf_code,
        meta=copy.deepcopy(config.meta),
        updated_at=config.updated_at,
    )


leaf_config_cache = LeafConfigCache()


__all__ = [
    "LeafConfigCache",
    "LeafStaticConfig",
    "leaf_config_cache",
    "load_leaf_control",
]
