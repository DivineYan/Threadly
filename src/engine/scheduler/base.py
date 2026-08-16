"""TriggerScheduler 接口 + DbPollScheduler 实现(M3, 补 M1 预埋 §5.2).

DbPollScheduler: 轮询 Trigger 表 type=cron, 到点建 Job. M3 最小实现(分钟级精度).
M2/M3 可换 ApsSchedulerAdapter, 上层(worker)无感.
cron 解析用 croniter(轻量纯 Python).
"""

from __future__ import annotations

import asyncio
import copy
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Optional

from loguru import logger as log

try:
    from croniter import croniter
except ImportError:  # croniter 未装时退化: 不支持 cron, 只能手动触发
    croniter = None  # type: ignore[assignment]

from src.database.models import Job, Trigger, WorkflowTemplate
from src.engine.template_cache import TemplateSnapshot
from src.utils import generate_id, generate_trace_id


class TriggerScheduler(ABC):
    """调度器抽象(M2/M3 换 ApsScheduler 不动上层)."""

    @abstractmethod
    async def start(self) -> None: ...

    @abstractmethod
    async def stop(self) -> None: ...


class DbPollScheduler(TriggerScheduler):
    """M3 最小: 轮询 Trigger 表, cron 表达式到点建 Job.
    精度受 poll_interval 限制(默认 60s, 满足分钟级对账/每日分析).
    幂等: last_fired_at 记录最后触发, 防同时刻重复建 Job.
    """

    def __init__(self, poll_interval: int = 60) -> None:
        self.poll_interval = poll_interval
        self._stop = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        if croniter is None:
            log.warning("croniter 未安装, DbPollScheduler 不生效(手动触发仍可用). pip install croniter")
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._loop())
        log.info("DbPollScheduler 启动, 轮询={}s", self.poll_interval)

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self._poll_once()
            except Exception:
                log.exception("DbPollScheduler 轮询异常")
            await asyncio.sleep(self.poll_interval)

    async def _poll_once(self) -> None:
        # 用本地 naive 时间(PG timestamp 无 tz, 读出即本地; 统一避免 aware/naive 比较)
        now = datetime.now()
        q = Trigger.select().where(
            (Trigger.type == "cron") & (Trigger.is_active == True)  # noqa: E712
        )
        triggers = await q.aio_execute()
        for t in triggers:
            expr = (t.config or {}).get("expression")
            if not expr:
                continue
            last_raw = (t.config or {}).get("last_fired_at")
            # base 时间: last_fired 或 trigger 创建时间(首次). 统一转 naive UTC 避免 aware/naive 比较.
            if last_raw:
                try:
                    b = datetime.fromisoformat(last_raw)
                    base = b.replace(tzinfo=None) if b.tzinfo else b
                except ValueError:
                    base = (t.created_at or now).replace(tzinfo=None) if (t.created_at and t.created_at.tzinfo) else (t.created_at or now)
            else:
                base = t.created_at or now
                if base.tzinfo:
                    base = base.replace(tzinfo=None)
            # 从 base 算下一次触发; 若 next <= now 说明到了该触发的时间
            try:
                cron = croniter(expr, base)
                next_fire = cron.get_next(datetime)
            except Exception:
                log.warning("Trigger {} cron 表达式非法: {}", t.code, expr)
                continue
            if next_fire <= now:
                await self._fire(t, datetime.now(timezone.utc))

    async def _fire(self, trigger: Trigger, now: datetime) -> None:
        """建 Job + 更新 last_fired_at(幂等: 同时刻重复建抛 IntegrityError 静默)."""
        # 校验模板存在
        tpl = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == trigger.template_code)
        if tpl is None:
            log.warning("Trigger {} 模板 {} 不存在, 跳过", trigger.code, trigger.template_code)
            return
        job_id = generate_id("job_")
        run_id = generate_trace_id()
        params = (trigger.config or {}).get("params") or {}
        # 可选: 触发器指定 prompt_variant_id(cron 分析批指定口径)
        snapshot = TemplateSnapshot(
            code=tpl.code,
            version=tpl.version,
            business=tpl.business,
            nodes=copy.deepcopy(tpl.nodes),
            edges=copy.deepcopy(tpl.edges),
        )
        extra: dict = {"workflow_snapshot": snapshot.to_dict()}
        pvid = params.get("prompt_variant_id")
        if pvid:
            from src.services import prompt_service as ps
            v = await ps.get_variant(pvid)
            if v:
                p = await ps.get_prompt_by_id(v.prompt_id)
                extra["prompt_variant"] = {
                    "prompt_id": v.prompt_id, "prompt_code": p.code if p else "",
                    "variant_id": v.id, "version": v.version, "body": v.body,
                    "rollout_status": v.rollout_status,
                }
        try:
            await Job.aio_create(
                id=job_id, run_id=run_id, business=tpl.business,
                template_code=trigger.template_code, template_version=tpl.version,
                status="queued", priority=100,
                trigger_source="cron", trigger_ref=trigger.code,
                idempotency_key=f"cron:{trigger.code}:{now.strftime('%Y%m%d%H%M')}",
                extra=extra,
            )
        except Exception as e:
            # 幂等命中(IntegrityError): 同时刻已建过, 静默
            if "duplicate key" in str(e).lower() or "unique" in str(e).lower():
                log.debug("Trigger {} 幂等命中, 跳过", trigger.code)
            else:
                log.warning("Trigger {} 建 Job 失败: {}", trigger.code, e)
            return
        # 更新 last_fired_at(写 config)
        cfg = dict(trigger.config or {})
        cfg["last_fired_at"] = now.isoformat()
        await Trigger.update(config=cfg).where(Trigger.id == trigger.id).aio_execute()
        log.info("Trigger {} 触发 → Job {} (template={})", trigger.code, job_id, trigger.template_code)


__all__ = ["TriggerScheduler", "DbPollScheduler"]
