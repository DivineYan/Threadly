"""Slot pool: 控制并发作业数(F0.2).

M1 单池(SinglePool). 预埋 BusinessPool 接口供 M2 按业务分池.
用 asyncio.Semaphore 实现, acquire 时占槽, release 时归还.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod


class SlotPool(ABC):
    """槽位池抽象(M2 切 BusinessPool 不动上层)."""

    @abstractmethod
    async def acquire(self) -> None: ...

    @abstractmethod
    def release(self) -> None: ...

    @abstractmethod
    def available(self) -> int: ...


class SinglePool(SlotPool):
    """M1: 全局单池, N 个槽位."""

    def __init__(self, size: int) -> None:
        self._sem = asyncio.Semaphore(size)
        self._size = size

    async def acquire(self) -> None:
        await self._sem.acquire()

    def release(self) -> None:
        self._sem.release()

    def available(self) -> int:
        # Semaphore._value 是当前可用数
        return self._sem._value  # type: ignore[attr-defined]


__all__ = ["SlotPool", "SinglePool"]
