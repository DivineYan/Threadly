"""熔断状态机(G2, §6.2; M6: Redis 共享 + 内存降级).

状态: closed(正常, 无 key) / open(熔断) / half_open(试探)
转换:
  closed --失败累计达阈值--> open(记 opened_at)
  open --冷却到期--> half_open(原子抢探针资格, 只放 1 个)
  half_open --试探成功--> closed(清 key)
  half_open --试探失败--> open(重置 opened_at)

M6: 状态存 Redis breaker:{leaf_code} Hash, 8 Worker 共享一份, Lua 原子转换.
- 探针资格靠 HSET probe_owner 原子抢, 防多 Worker 同时探针打死恢复中的叶子.
- key 带 TTL 防永久脏状态.
降级: Redis 挂/禁用 → 退进程内内存(现状行为, 多 Worker 各自计数).
DB(LeafRegistration)留观测/重启兜底; 运行态事实源是 Redis.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from loguru import logger as log

from src.config import EngineSettings
from src.engine.redis_client import redis_cache
from src.utils import generate_id


# ---- Lua: allow ----
# 返回 1(放行: closed / 抢到探针) / 0(拒绝: open 冷却中 / 探针被占)
_ALLOW_LUA = """
local h = redis.call('HGETALL', KEYS[1])
if #h == 0 then return 1 end  -- 无记录 = closed
local state, opened_at, probe_owner = 'closed', '0', ''
for i=1,#h,2 do
  if h[i]=='state' then state=h[i+1]
  elseif h[i]=='opened_at' then opened_at=h[i+1]
  elseif h[i]=='probe_owner' then probe_owner=h[i+1] end
end
if state == 'closed' then return 1 end
if state == 'open' then
  if (tonumber(opened_at) or 0) + tonumber(ARGV[1]) <= tonumber(ARGV[2]) then
    redis.call('HMSET', KEYS[1], 'state','half_open','probe_owner',ARGV[3])
    redis.call('EXPIRE', KEYS[1], ARGV[4])
    return 1  -- 转 half_open 并抢探针
  end
  return 0
end
if state == 'half_open' then
  if probe_owner == '' then
    redis.call('HSET', KEYS[1], 'probe_owner', ARGV[3])
    return 1
  end
  return 0  -- 别人在探
end
return 1
"""

# ---- Lua: record_success ----
# 返回 1(half_open→closed 状态变化) / 0(无变化)
_SUCCESS_LUA = """
local h = redis.call('HGETALL', KEYS[1])
if #h == 0 then return 0 end
local state = 'closed'
for i=1,#h,2 do if h[i]=='state' then state=h[i+1] end end
if state == 'half_open' then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
"""

# ---- Lua: record_failure ----
# 返回 1(trip/reopen 状态变化) / 0(仅计数)
_FAILURE_LUA = """
local h = redis.call('HGETALL', KEYS[1])
local threshold = tonumber(ARGV[1])
local now = ARGV[2]
local ttl = ARGV[3]
if #h == 0 then
  redis.call('HMSET', KEYS[1], 'state','closed','failure_count','1','opened_at','','probe_owner','')
  redis.call('EXPIRE', KEYS[1], ttl)
  if 1 >= threshold then
    redis.call('HMSET', KEYS[1], 'state','open','opened_at',now,'probe_owner','')
    return 1
  end
  return 0
end
local state, failure_count = 'closed', '0'
for i=1,#h,2 do
  if h[i]=='state' then state=h[i+1]
  elseif h[i]=='failure_count' then failure_count=h[i+1] end
end
if state == 'half_open' then
  redis.call('HMSET', KEYS[1], 'state','open','opened_at',now,'probe_owner','')
  redis.call('EXPIRE', KEYS[1], ttl)
  return 1
end
local fc = tonumber(failure_count) + 1
if fc >= threshold then
  redis.call('HMSET', KEYS[1], 'state','open','failure_count',tostring(fc),'opened_at',now,'probe_owner','')
  redis.call('EXPIRE', KEYS[1], ttl)
  return 1
end
redis.call('HSET', KEYS[1], 'failure_count', tostring(fc))
redis.call('EXPIRE', KEYS[1], ttl)
return 0
"""


def _now_ts() -> int:
    return int(datetime.now(timezone.utc).timestamp())


class CircuitBreaker:
    """单叶子熔断器. Redis 共享态优先, eval 降级退内存."""

    def __init__(self, leaf_code: str, settings: EngineSettings) -> None:
        self.leaf_code = leaf_code
        self.threshold = settings.circuit_failure_threshold
        self.cooldown = settings.circuit_cooldown_seconds
        self.probes = settings.circuit_half_open_probes
        self._ttl = max(settings.circuit_cooldown_seconds * 10, 60)  # 状态 key TTL, 下限 60s 防 cooldown=0 致 EXPIRE 0 删 key
        # 内存降级态(Redis 不可用时用)
        self._state = "closed"
        self._failure_count = 0
        self._opened_at: Optional[datetime] = None
        self._half_open_used = 0

    @property
    def _key(self) -> str:
        return f"breaker:{self.leaf_code}"

    # ---- 公共接口(async) ----

    async def allow(self) -> bool:
        """放行? closed / 抢到探针 → True; open / 探针被占 → False."""
        probe_token = generate_id("probe_")
        result = await redis_cache.eval(
            _ALLOW_LUA,
            keys=[self._key],
            args=[str(self.cooldown), str(_now_ts()), probe_token, str(self._ttl)],
        )
        if result is None:
            return self._mem_allow()  # 降级
        return result == 1

    async def record_success(self) -> bool:
        """half_open 试探成功 → closed. 返回是否状态变化(供观测回写)."""
        result = await redis_cache.eval(_SUCCESS_LUA, keys=[self._key], args=[str(self._ttl)])
        if result is None:
            return self._mem_record_success()
        if result == 1:
            log.info("叶子 {} half_open 试探成功, 恢复 closed", self.leaf_code)
        return result == 1

    async def record_failure(self) -> bool:
        """closed 累加达阈值 → open; half_open 探针失败 → reopen. 返回是否状态变化."""
        result = await redis_cache.eval(
            _FAILURE_LUA,
            keys=[self._key],
            args=[str(self.threshold), str(_now_ts()), str(self._ttl)],
        )
        if result is None:
            return self._mem_record_failure()
        if result == 1:
            log.warning("叶子 {} 失败达阈值/探针失败, 熔断 open", self.leaf_code)
        return result == 1

    def snapshot(self) -> dict:
        """供观测/回写 DB. Redis 模式下读内存降级镜像(仅降级时准确).
        正常模式 DB 观测滞后可接受; 精确态读 Redis(运营 dashboard 另接)."""
        return {
            "state": self._state,
            "failure_count": self._failure_count,
            "opened_at": self._opened_at.isoformat() if self._opened_at else None,
        }

    # ---- 内存降级(沿用 M1 逻辑) ----

    @property
    def _mem_state(self) -> str:
        if self._state == "open" and self._opened_at:
            if (datetime.now(timezone.utc) - self._opened_at).total_seconds() >= self.cooldown:
                self._state = "half_open"
                self._half_open_used = 0
        return self._state

    def _mem_allow(self) -> bool:
        s = self._mem_state
        if s == "closed":
            return True
        if s == "half_open":
            if self._half_open_used < self.probes:
                self._half_open_used += 1
                return True
            return False
        return False

    def _mem_record_success(self) -> bool:
        before = (self._state, self._failure_count, self._opened_at)
        if self._state == "half_open":
            log.info("叶子 {} half_open 试探成功(降级态), 恢复 closed", self.leaf_code)
        self._state = "closed"
        self._failure_count = 0
        self._opened_at = None
        return before != (self._state, self._failure_count, self._opened_at)

    def _mem_record_failure(self) -> bool:
        self._failure_count += 1
        if self._state == "half_open":
            self._mem_trip_open()
            log.warning("叶子 {} half_open 试探失败(降级态), 重新 open", self.leaf_code)
        elif self._state == "closed" and self._failure_count >= self.threshold:
            self._mem_trip_open()
            log.warning("叶子 {} 失败累计 {} 达阈值(降级态), 熔断 open",
                        self.leaf_code, self._failure_count)
        return True

    def _mem_trip_open(self) -> None:
        self._state = "open"
        self._opened_at = datetime.now(timezone.utc)


__all__ = ["CircuitBreaker"]
