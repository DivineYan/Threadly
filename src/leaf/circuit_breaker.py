"""熔断状态机(G2, §6.2).

状态: closed(正常) / open(熔断中, fail-fast) / half_open(试探)
转换:
  closed --失败累计达阈值--> open(记 opened_at)
  open --冷却到期--> half_open(放 1 个试探请求)
  half_open --试探成功--> closed(清计数)
  half_open --试探失败--> open(重置 opened_at)
M1 单进程: 内存维护实时状态 + 失败计数; DB 记持久状态(LeafRegistration)供观测/重启恢复.
M2 多worker: 状态共享从内存升级到 DB 原子更新或 Redis.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from loguru import logger as log

from src.config import EngineSettings


class CircuitBreaker:
    """单叶子熔断器(内存态, M1)."""

    def __init__(self, leaf_code: str, settings: EngineSettings) -> None:
        self.leaf_code = leaf_code
        self.threshold = settings.circuit_failure_threshold
        self.cooldown = settings.circuit_cooldown_seconds
        self.probes = settings.circuit_half_open_probes
        # 内存状态
        self._state = "closed"
        self._failure_count = 0
        self._opened_at: Optional[datetime] = None
        self._half_open_used = 0  # half_open 态已放试探数

    @property
    def state(self) -> str:
        """当前状态(若 open 且冷却到期, 自动转 half_open)."""
        if self._state == "open" and self._opened_at:
            if (datetime.now(timezone.utc) - self._opened_at).total_seconds() >= self.cooldown:
                self._state = "half_open"
                self._half_open_used = 0
        return self._state

    def allow(self) -> bool:
        """是否放行本次调用. closed/half_open(配额内) 放行; open 拒绝."""
        s = self.state
        if s == "closed":
            return True
        if s == "half_open":
            if self._half_open_used < self.probes:
                self._half_open_used += 1
                return True
            return False
        return False  # open

    def record_success(self) -> bool:
        before = (self._state, self._failure_count, self._opened_at)
        if self._state == "half_open":
            log.info("叶子 {} half_open 试探成功, 恢复 closed", self.leaf_code)
        self._state = "closed"
        self._failure_count = 0
        self._opened_at = None
        return before != (self._state, self._failure_count, self._opened_at)

    def record_failure(self) -> bool:
        self._failure_count += 1
        if self._state == "half_open":
            # 试探失败, 重新熔断
            self._trip_open()
            log.warning("叶子 {} half_open 试探失败, 重新 open", self.leaf_code)
        elif self._state == "closed" and self._failure_count >= self.threshold:
            self._trip_open()
            log.warning("叶子 {} 失败累计 {} 达阈值, 熔断 open", self.leaf_code, self._failure_count)
        return True

    def _trip_open(self) -> None:
        self._state = "open"
        self._opened_at = datetime.now(timezone.utc)

    def snapshot(self) -> dict:
        """供观测/回写 DB."""
        return {
            "state": self.state,
            "failure_count": self._failure_count,
            "opened_at": self._opened_at.isoformat() if self._opened_at else None,
        }


__all__ = ["CircuitBreaker"]
