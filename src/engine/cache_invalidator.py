"""Pub/Sub 失效订阅器(M6).

后台 task 订阅 cfg:* 通道, 收到配置变更通知后清对应本地 L1 缓存.
Redis 离线期间发的通知会丢失, 靠 L1 短 TTL(5s)兜底自愈.

通道约定:
  cfg:workflow:{code}  → template_cache 清该 code 的 active + 全 legacy 版本
  cfg:prompt:{code}    → (此刀 prompt 无 L1, 占位; 加 L1 后接入)
  cfg:leaf:{code}      → leaf_config_cache 清该 code 的 static

注意: 发布端的 DELETE key 已让 L2 全局即时失效; 本订阅仅清各 Worker 本地 L1,
使"本地 5s TTL 滞后"收敛到"即时". 没有 L1 的缓存本订阅对其 noop.
"""

from __future__ import annotations

import asyncio
import re
from typing import Optional

from loguru import logger as log

from src.engine.redis_client import redis_cache


_CFG_PATTERN = "cfg:*"

_WORKFLOW_RE = re.compile(r"^cfg:workflow:(.+)$")
_PROMPT_RE = re.compile(r"^cfg:prompt:(.+)$")
_LEAF_RE = re.compile(r"^cfg:leaf:(.+)$")


class CacheInvalidator:
    """订阅 cfg:* 并清本地 L1. 一个 Worker 一个实例."""

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()
        # L1 持有者, 由 worker 启动时注入; None 表示该类缓存无 L1 或未接入
        self._template_cache = None
        self._leaf_config_cache = None

    def attach_template_cache(self, cache) -> None:
        self._template_cache = cache

    def attach_leaf_config_cache(self, cache) -> None:
        self._leaf_config_cache = cache

    async def start(self) -> None:
        if not redis_cache.enabled:
            return  # Redis 禁用/降级, 无需订阅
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
        """订阅循环: 断线后周期重连直到 stop."""
        while not self._stop.is_set():
            try:
                await self._run_subscription()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Pub/Sub 订阅异常, 5s 后重连: {}", e)
            if self._stop.is_set():
                break
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=5.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                pass

    async def _run_subscription(self) -> None:
        pubsub = await redis_cache.psubscribe(_CFG_PATTERN)
        if pubsub is None:
            # 订阅未能建立(降级), 等 _loop 重试
            raise RuntimeError("psubscribe returned None")
        try:
            async for message in pubsub.listen():
                if self._stop.is_set():
                    break
                if message["type"] not in ("pmessage", "message"):
                    continue
                channel = message.get("channel") or ""
                if isinstance(channel, bytes):
                    channel = channel.decode("utf-8", errors="ignore")
                self._dispatch(channel)
        finally:
            try:
                await pubsub.close()
            except Exception:
                pass

    def _dispatch(self, channel: str) -> None:
        m = _WORKFLOW_RE.match(channel)
        if m:
            code = m.group(1)
            if self._template_cache is not None:
                self._template_cache.invalidate(code)
            return
        m = _LEAF_RE.match(channel)
        if m:
            code = m.group(1)
            if self._leaf_config_cache is not None:
                self._leaf_config_cache.invalidate(code)
            return
        m = _PROMPT_RE.match(channel)
        if m:
            # 此刀 prompt 无 L1; L2 已被发布端 DELETE, 全局即时失效.
            # 加 L1 后在此接入.
            return


cache_invalidator = CacheInvalidator()


__all__ = ["CacheInvalidator", "cache_invalidator"]
