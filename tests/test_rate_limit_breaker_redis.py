"""M6 限流 + 熔断 Redis Lua 集成测试(需真实 Redis).

无 Redis 时 skip. 每个测试单次 asyncio.run(setup + scenario + cleanup), 避免 loop 重用.
降级路径测试见 test_rate_limit_breaker.py.
"""

from __future__ import annotations

import asyncio

import pytest
import redis.asyncio as r

from src.engine.redis_client import redis_cache
from src.leaf.rate_limiter import LeafRateLimiter
from src.leaf.circuit_breaker import CircuitBreaker
from src.config import EngineSettings

_REDIS_URL = "redis://127.0.0.1:6379/0"


def _run(coro):
    return asyncio.new_event_loop() and asyncio.run(coro)


async def _ensure_redis_cache():
    """start redis_cache(若未启)."""
    await redis_cache.stop()
    await redis_cache.start()
    return redis_cache.enabled


async def _cleanup(patterns):
    c = r.from_url(_REDIS_URL, decode_responses=True, protocol=2)
    try:
        for pat in patterns:
            async for k in c.scan_iter(match=pat):
                await c.delete(k)
    finally:
        await c.aclose()


def _run_async(aw):
    """每个测试用独立 loop 避免 'Event loop is closed'."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(aw)
    finally:
        loop.close()


def _redis_available() -> bool:
    async def probe():
        c = r.from_url(_REDIS_URL, decode_responses=True, protocol=2)
        try:
            return await c.ping()
        finally:
            await c.aclose()
    try:
        return _run_async(probe())
    except Exception:
        return False


REDIS_AVAILABLE = _redis_available()


# ---- 限流 Lua ----

def test_rate_limit_caps_concurrency_and_releases():
    if not REDIS_AVAILABLE:
        pytest.skip("Redis 不可用")

    async def scenario():
        await _ensure_redis_cache()
        await _cleanup(["concurrency:test_leaf_a*", "lease:test_leaf_a*"])
        rl = LeafRateLimiter()
        t1 = await rl.acquire("test_leaf_a", limit=2, lease_ttl_seconds=60)
        t2 = await rl.acquire("test_leaf_a", limit=2, lease_ttl_seconds=60)
        assert t1 and t2
        with pytest.raises(Exception):
            await rl.acquire("test_leaf_a", limit=2, lease_ttl_seconds=60)
        await rl.release("test_leaf_a", t1)
        t3 = await rl.acquire("test_leaf_a", limit=2, lease_ttl_seconds=60)
        assert t3
        await rl.release("test_leaf_a", t2)
        await rl.release("test_leaf_a", t3)

    _run_async(scenario())


def test_rate_limit_lease_ttl_recovers_after_crash():
    if not REDIS_AVAILABLE:
        pytest.skip("Redis 不可用")

    async def scenario():
        await _ensure_redis_cache()
        await _cleanup(["concurrency:test_leaf_crash*", "lease:test_leaf_crash*"])
        rl = LeafRateLimiter()
        t = await rl.acquire("test_leaf_crash", limit=1, lease_ttl_seconds=1)
        assert t
        with pytest.raises(Exception):
            await rl.acquire("test_leaf_crash", limit=1, lease_ttl_seconds=1)
        await asyncio.sleep(1.2)
        t2 = await rl.acquire("test_leaf_crash", limit=1, lease_ttl_seconds=60)
        assert t2
        await rl.release("test_leaf_crash", t2)

    _run_async(scenario())


# ---- 熔断 Lua ----

def test_breaker_trips_and_rejects_after_threshold():
    if not REDIS_AVAILABLE:
        pytest.skip("Redis 不可用")

    async def scenario():
        await _ensure_redis_cache()
        await _cleanup(["breaker:test_breaker_a*"])
        b = CircuitBreaker("test_breaker_a", EngineSettings(
            circuit_failure_threshold=3, circuit_cooldown_seconds=60))
        assert await b.allow() is True
        await b.record_failure()
        await b.record_failure()
        assert await b.allow() is True
        await b.record_failure()
        assert await b.allow() is False

    _run_async(scenario())


def test_breaker_half_open_probe_then_recover():
    if not REDIS_AVAILABLE:
        pytest.skip("Redis 不可用")

    async def scenario():
        await _ensure_redis_cache()
        await _cleanup(["breaker:test_breaker_b*"])
        b = CircuitBreaker("test_breaker_b", EngineSettings(
            circuit_failure_threshold=1, circuit_cooldown_seconds=0))
        await b.record_failure()
        assert await b.allow() is True
        assert await b.record_success() is True
        assert await b.allow() is True

    _run_async(scenario())


def test_breaker_half_open_probe_failure_reopens():
    if not REDIS_AVAILABLE:
        pytest.skip("Redis 不可用")

    async def scenario():
        await _ensure_redis_cache()
        await _cleanup(["breaker:test_breaker_c*"])
        b = CircuitBreaker("test_breaker_c", EngineSettings(
            circuit_failure_threshold=1, circuit_cooldown_seconds=0))
        await b.record_failure()
        assert await b.allow() is True  # half_open 探针
        assert await b.record_failure() is True  # 探针失败 → reopen

    _run_async(scenario())
