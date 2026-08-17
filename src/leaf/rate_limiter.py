"""全局 Leaf 并发限流(M6): Redis Lua + 带租约令牌.

解决跨 Worker 全局并发失真: 单进程 SlotPool 只限单机, 8 Worker 合打超额.
Redis Lua 原子"检查额度+扣减+发租约", 无窗口不超发; 租约 TTL 兜底 Worker 崩溃名额回收.

与 Job 租约(PG)区分: 此处令牌与 Job 状态无关, 走 Redis; Job 崩溃靠 PG Reaper 回收,
限流令牌靠 lease TTL 自过期. 两者同名不同物.

key:
  concurrency:{leaf_code}      当前占用计数(带 TTL 兜底)
  lease:{leaf_code}:{token_id} 单令牌租约(SETEX)

降级: Redis 挂 / concurrency_limit=None → acquire 返回 True(放行, 退本地 SlotPool 约束).
"""

from __future__ import annotations

from src.engine.redis_client import redis_cache
from src.utils import generate_id


# acquire: 超额返回 0, 成功返回 1
_ACQUIRE_LUA = """
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if cur >= tonumber(ARGV[1]) then
  return 0
end
redis.call('INCR', KEYS[1])
redis.call('SETEX', KEYS[2], ARGV[2], '1')
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
"""

# release: 我的租约还在才 DECR (DEL 返回1); 租约已被 TTL 收走则不重复减
_RELEASE_LUA = """
if redis.call('DEL', KEYS[2]) == 1 then
  redis.call('DECR', KEYS[1])
  return 1
end
return 0
"""


class LeafRateLimiter:
    """单例. concurrency_limit=None 的叶子不限流.

    acquire 返回 token_id(占用成功, 需配对 release)或 None(无限制/降级/抢不到).
    调用方: token=await acquire(...); if token is None and 抢不到 → 失败;
              finally: if token: await release(...).
    """

    async def acquire(
        self, leaf_code: str, limit: int | None, lease_ttl_seconds: int
    ) -> str | None:
        """占一个全局并发名额.

        返回值:
          token_id(str) — 占用成功, 调用方须在结束时 release
          None          — 无限额(limit None) 或 Redis 不可用(降级放行, 无需 release)
        抢不到(超额) 抛 LeafRateLimited 由上层转成失败; 此方法本身返回 token 或抛.
        """
        if limit is None or limit <= 0:
            return None  # 无限额, 不占名额
        token_id = generate_id("lk_")
        result = await redis_cache.eval(
            _ACQUIRE_LUA,
            keys=[f"concurrency:{leaf_code}", f"lease:{leaf_code}:{token_id}"],
            args=[str(limit), str(lease_ttl_seconds)],
        )
        if result is None:
            # Redis 挂/禁用 → 降级放行(无计数, 无需 release)
            return None
        if result == 1:
            return token_id
        # 超额
        from src.leaf.client import LeafCallError
        raise LeafCallError(f"叶子 {leaf_code} 全局并发已满(limit={limit}), 稍后重试")

    async def release(self, leaf_code: str, token_id: str) -> None:
        """归还名额. 租约已过期被收走则 noop(防重复减)."""
        await redis_cache.eval(
            _RELEASE_LUA,
            keys=[f"concurrency:{leaf_code}", f"lease:{leaf_code}:{token_id}"],
            args=[],
        )


leaf_rate_limiter = LeafRateLimiter()


__all__ = ["LeafRateLimiter", "leaf_rate_limiter"]
