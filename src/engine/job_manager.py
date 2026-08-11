"""JobManager: 队列消费 + 槽位 + 起-runner(主轴一).

后台循环(轮询, M1):
  fetch queued jobs → claim_job(乐观锁) → acquire slot →
  load template → WorkflowRunner.run() → release slot
"""

from __future__ import annotations

import asyncio
from typing import Optional

from loguru import logger as log

from src.config import EngineSettings
from src.engine import dao
from src.engine.slot_pool import SlotPool, SinglePool
from src.engine.workflow_runner import WorkflowRunner


class JobManager:
    """作业管理器: 消费队列, 调度 runner."""

    def __init__(self, engine_settings: EngineSettings) -> None:
        self.settings = engine_settings
        self.slot_pool: SlotPool = SinglePool(engine_settings.slot_pool_size)
        self._stop = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._loop())
        log.info("JobManager 已启动, 槽位={}, 轮询={}s",
                 self.settings.slot_pool_size, self.settings.queue_poll_interval_seconds)

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        log.info("JobManager 已停止")

    async def _loop(self) -> None:
        interval = self.settings.queue_poll_interval_seconds
        while not self._stop.is_set():
            try:
                jobs = await dao.fetch_queued_jobs(limit=self.settings.slot_pool_size)
                for job in jobs:
                    asyncio.create_task(self._run_one_job(job))
            except Exception:
                log.exception("JobManager 轮询异常")
            await asyncio.sleep(interval)

    async def _run_one_job(self, job) -> None:
        """单独协程跑一个 Job: 抢占 → 取槽 → 跑 runner."""
        claimed = await dao.claim_job(job.id)
        if claimed == 0:
            return  # 被别的 worker 抢了
        await self.slot_pool.acquire()
        try:
            template = await dao.get_active_template(job.template_code)
            if template is None:
                await dao.finish_job(job.id, "failed", error=f"模板 {job.template_code} 不存在")
                return
            runner = WorkflowRunner(job, template)
            await runner.run()
        except Exception as e:
            log.exception("Job {} 运行异常", job.id)
            await dao.finish_job(job.id, "failed", error=str(e))
        finally:
            self.slot_pool.release()


__all__ = ["JobManager"]
