"""Redis L2 缓存客户端(M6).

定位:跨机共享缓存 + Pub/Sub 失效通知,不是为提速(提速靠现有 L1).
降级:Redis 不可用或 enabled=False 时, 所有读返回 None(miss), 所有写/发布静默.
绝不抛 RedisError 到调用方——缓存层失败必须能回源 PG 继续业务.

Job 租约/心跳/Reaper/Fencing 不经过此客户端(留 PG, 与 Job 状态同事务).
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator, Optional

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from loguru import logger as log

from src.config import get_settings


class RedisCache:
    """单例 Redis L2. 所有方法降级安全."""

    def __init__(self) -> None:
        self._client: Optional[aioredis.Redis] = None
        self._enabled = False
        self._started = False

    @property
    def enabled(self) -> bool:
        return self._enabled and self._started

    async def start(self) -> None:
        settings = get_settings().redis
        if not settings.enabled:
            self._enabled = False
            self._started = True
            log.info("Redis L2 已禁用(REDIS_ENABLED=false), 全程直查 PG")
            return
        try:
            self._client = aioredis.from_url(
                settings.url,
                decode_responses=True,
                socket_timeout=settings.socket_timeout_seconds,
                socket_connect_timeout=settings.socket_timeout_seconds,
                protocol=2,  # 兼容 Redis < 6(不支持 RESP3 HELLO 握手)
            )
            await self._client.ping()
            self._enabled = True
            self._started = True
            log.info("Redis L2 已连接: {}", settings.url)
        except Exception as e:
            # 连不上不阻塞 Worker 启动, 降级直查 PG
            self._enabled = False
            self._started = True
            self._client = None
            log.warning("Redis L2 连接失败, 降级直查 PG: {}", e)

    async def stop(self) -> None:
        if self._client is not None:
            try:
                await self._client.aclose()
            except Exception:
                pass
        self._client = None
        self._started = False
        self._enabled = False

    # ---- L2 读写(全部降级) ----

    async def get_json(self, key: str) -> Optional[Any]:
        """读 JSON. miss/禁用/异常 均返回 None."""
        if not self.enabled or self._client is None:
            return None
        try:
            raw = await self._client.get(key)
        except RedisError as e:
            log.warning("Redis GET 失败 key={}, 降级回源: {}", key, e)
            return None
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return None

    async def set_json(self, key: str, value: Any, ttl_seconds: int) -> bool:
        """写 JSON 带 TTL. 禁用/异常 静默."""
        if not self.enabled or self._client is None:
            return False
        try:
            await self._client.set(key, json.dumps(value), ex=ttl_seconds)
            return True
        except RedisError as e:
            log.warning("Redis SET 失败 key={}, 忽略: {}", key, e)
            return False

    async def delete(self, key: str) -> bool:
        if not self.enabled or self._client is None:
            return False
        try:
            await self._client.delete(key)
            return True
        except RedisError as e:
            log.warning("Redis DELETE 失败 key={}, 忽略: {}", key, e)
            return False

    async def eval(self, script: str, keys: list[str], args: list[str]) -> Optional[Any]:
        """执行 Lua 脚本(限流/熔断用). 降级返回 None(调用方按"放行/退化"处理)."""
        if not self.enabled or self._client is None:
            return None
        try:
            return await self._client.eval(script, len(keys), *keys, *args)
        except RedisError as e:
            log.warning("Redis EVAL 失败, 降级: {}", e)
            return None

    async def publish(self, channel: str, message: str) -> bool:
        """广播失效通知. 禁用/异常 静默(靠 TTL 兜底)."""
        if not self.enabled or self._client is None:
            return False
        try:
            await self._client.publish(channel, message)
            return True
        except RedisError as e:
            log.warning("Redis PUBLISH 失败 chan={}, 忽略(靠 TTL 兜底): {}", channel, e)
            return False

    async def psubscribe(self, pattern: str) -> Optional[AsyncIterator]:
        """订阅 pattern. 返回消息迭代器或 None(禁用/失败).

        调用方应在后台 task 中迭代; 断线由调用方重连.
        """
        if not self.enabled or self._client is None:
            return None
        try:
            pubsub = self._client.pubsub()
            await pubsub.psubscribe(pattern)
            return pubsub  # type: ignore[return-value]
        except RedisError as e:
            log.warning("Redis PSUBSCRIBE 失败 pattern={}, 忽略: {}", pattern, e)
            return None


redis_cache = RedisCache()


__all__ = ["RedisCache", "redis_cache"]
