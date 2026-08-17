"""M6 限流 + 熔断 降级路径测试(Redis 禁用 → 退内存/放行).

Redis Lua 路径需真实 Redis, 留集成测试(本环境无 Redis, 此处只测降级安全).
降级是底线: Redis 挂时限流不过死、熔断仍工作(退进程内).
"""

import asyncio

from src.config import EngineSettings
from src.leaf.circuit_breaker import CircuitBreaker
from src.leaf.rate_limiter import LeafRateLimiter


# ---- 限流降级 ----

def test_rate_limiter_no_limit_passes():
    async def scenario():
        rl = LeafRateLimiter()
        # concurrency_limit=None → 不限流, acquire 返回 None(无需 release)
        token = await rl.acquire("any", None, 60)
        assert token is None

    asyncio.run(scenario())


def test_rate_limiter_degrades_when_redis_disabled(monkeypatch):
    """Redis 禁用下, 即便有 limit 也降级放行(eval 返回 None)."""
    async def scenario():
        from src.leaf.rate_limiter import leaf_rate_limiter
        from src.engine.redis_client import redis_cache

        # redis_cache 默认未 start → enabled False → eval 返回 None
        assert not redis_cache.enabled
        token = await leaf_rate_limiter.acquire("shopee", limit=5, lease_ttl_seconds=60)
        assert token is None  # 降级放行, 无需 release

    asyncio.run(scenario())


# ---- 熔断降级(内存状态机) ----

def test_breaker_trips_after_threshold_in_degraded_mode():
    async def scenario():
        # redis_cache 未 start → eval None → 走 _mem_* 降级
        breaker = CircuitBreaker("inv", EngineSettings(circuit_failure_threshold=3))
        assert await breaker.allow() is True  # closed
        assert await breaker.record_failure() is True  # 计数, 未 trip
        assert await breaker.allow() is True
        assert await breaker.record_failure() is True
        await breaker.record_failure()  # 第3次 → trip open
        # open 态拒绝
        assert await breaker.allow() is False

    asyncio.run(scenario())


def test_breaker_half_open_probe_succeeds_in_degraded_mode(monkeypatch):
    async def scenario():
        # 强制降级: 禁 Redis; cooldown 设 0 使 open 立即转 half_open
        breaker = CircuitBreaker(
            "inv", EngineSettings(circuit_failure_threshold=1, circuit_cooldown_seconds=0),
        )
        await breaker.record_failure()  # trip open
        # cooldown=0 → _mem_state 转 half_open, 放 1 探针
        assert await breaker.allow() is True
        # 探针成功 → closed
        assert await breaker.record_success() is True
        assert await breaker.allow() is True  # 恢复 closed

    asyncio.run(scenario())


def test_breaker_closed_success_returns_false_no_state_change():
    async def scenario():
        breaker = CircuitBreaker("inv", EngineSettings())
        # closed 态成功: 无状态变化 → False(防误清计数/误回写)
        assert await breaker.record_success() is False

    asyncio.run(scenario())


if __name__ == "__main__":
    for fn in [
        test_rate_limiter_no_limit_passes,
        test_rate_limiter_degrades_when_redis_disabled,
        test_breaker_trips_after_threshold_in_degraded_mode,
        test_breaker_half_open_probe_succeeds_in_degraded_mode,
        test_breaker_closed_success_returns_false_no_state_change,
    ]:
        fn()
        print("ok:", fn.__name__)
