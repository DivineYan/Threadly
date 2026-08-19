"""JobManager: 队列消费 + 槽位 + 起-runner(主轴一).

后台循环(轮询, M1):
  fetch queued jobs → claim_job(乐观锁) → acquire slot →
  load template → WorkflowRunner.run() → release slot
"""

from __future__ import annotations

import asyncio
import copy
from typing import Optional
from uuid import uuid4

from loguru import logger as log

from src.config import EngineSettings
from src.engine import dao
from src.engine.slot_pool import SlotPool, SinglePool
from src.engine.template_cache import TemplateCache, TemplateSnapshot
from src.engine.workflow_runner import WorkflowRunner
from src.engine.job_lease import JobLeaseGuard, JobLeaseLost
from src.engine.redis_client import redis_cache


class JobManager:
    """作业管理器: 消费队列, 调度 runner."""

    def __init__(self, engine_settings: EngineSettings) -> None:
        self.settings = engine_settings
        self.slot_pool: SlotPool = SinglePool(engine_settings.slot_pool_size)
        self.template_cache = TemplateCache(
            loader=dao.get_active_template, l2=redis_cache,
        )
        self.worker_id = f"worker-{uuid4().hex}"
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._running_tasks: set[asyncio.Task] = set()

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
            self._task = None
        active = list(self._running_tasks)
        if active:
            _, pending = await asyncio.wait(
                active,
                timeout=self.settings.graceful_shutdown_seconds,
            )
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            self._running_tasks.difference_update(active)
        log.info("JobManager 已停止")

    async def _loop(self) -> None:
        interval = self.settings.queue_poll_interval_seconds
        while not self._stop.is_set():
            self._wake.clear()
            try:
                claimed = await self._poll_once()
            except Exception:
                log.exception("JobManager 轮询异常")
                claimed = 0
            if claimed:
                await asyncio.sleep(0)
                continue
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=interval)
            except TimeoutError:
                pass

    async def _poll_once(self) -> int:
        capacity = min(self.slot_pool.available(), self.settings.claim_batch_size)
        if capacity <= 0:
            return 0
        jobs = await dao.claim_queued_jobs(
            self.worker_id,
            limit=capacity,
            lease_seconds=self.settings.job_lease_seconds,
        )
        for job in jobs:
            task = asyncio.create_task(self._run_claimed_job(job))
            self._running_tasks.add(task)
            task.add_done_callback(self._on_task_done)
        return len(jobs)

    def _on_task_done(self, task: asyncio.Task) -> None:
        self._running_tasks.discard(task)
        self._wake.set()

    async def _run_claimed_job(self, job) -> None:
        """Run a job already atomically claimed for this worker."""
        await self.slot_pool.acquire()
        lease_guard = JobLeaseGuard(
            job_id=job.id,
            worker_id=self.worker_id,
            lease_seconds=self.settings.job_lease_seconds,
            heartbeat_interval_seconds=self.settings.heartbeat_interval_seconds,
        )
        lease_guard.start()
        runner_task: Optional[asyncio.Task] = None
        lease_lost_task: Optional[asyncio.Task] = None
        try:
            template = await self._resolve_template(job)
            if template is None:
                await dao.finish_owned_job(
                    job.id,
                    self.worker_id,
                    "failed",
                    error=(
                        f"模板 {job.template_code} 版本 "
                        f"{getattr(job, 'template_version', None)} 不存在"
                    ),
                )
                return
            runner = WorkflowRunner(
                job,
                template,
                worker_id=self.worker_id,
                ownership_check=lease_guard.assert_owned,
            )
            runner_task = asyncio.create_task(runner.run())
            lease_lost_task = asyncio.create_task(lease_guard.ownership_lost.wait())
            done, _ = await asyncio.wait(
                {runner_task, lease_lost_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if lease_lost_task in done and not runner_task.done():
                runner_task.cancel()
                await asyncio.gather(runner_task, return_exceptions=True)
                raise JobLeaseLost(f"job {job.id} lease ownership lost")
            lease_lost_task.cancel()
            await asyncio.gather(lease_lost_task, return_exceptions=True)
            await runner_task
        except JobLeaseLost:
            log.warning("Job {} lease lost; stale worker stops", job.id)
        except Exception as e:
            log.exception("Job {} 运行异常", job.id)
            await dao.finish_owned_job(job.id, self.worker_id, "failed", error=str(e))
        finally:
            child_tasks = [
                task for task in (runner_task, lease_lost_task)
                if task is not None and not task.done()
            ]
            for task in child_tasks:
                task.cancel()
            if child_tasks:
                await asyncio.gather(*child_tasks, return_exceptions=True)
            await lease_guard.stop()
            self.slot_pool.release()

    async def _resolve_template(self, job) -> Optional[TemplateSnapshot]:
        """Resolve a Job's immutable snapshot or a matching legacy template."""
        extra = getattr(job, "extra", None) or {}
        snapshot = extra.get("workflow_snapshot")
        if snapshot is not None:
            return TemplateSnapshot(
                code=snapshot["code"],
                version=snapshot["version"],
                business=snapshot["business"],
                nodes=copy.deepcopy(snapshot["nodes"]),
                edges=copy.deepcopy(snapshot["edges"]),
            )

        version = getattr(job, "template_version", None)
        if version is None:
            return await dao.get_active_template(job.template_code)
        return await self.template_cache.get_legacy(job.template_code, version)


__all__ = ["JobManager"]
