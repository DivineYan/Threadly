"""Job API: 作业创建/查询/取消/重试/轨迹."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from src.engine import dao
from src.engine.pipeline import AbortPipeline, PipelineContext, build_default_pipeline

router = APIRouter(prefix="/api/v1/jobs", tags=["Job"])


class JobCreateRequest(BaseModel):
    template_code: str
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = 100
    trigger_source: str = "manual"
    idempotency_key: Optional[str] = None
    prompt_variant_id: Optional[str] = None  # M3: 显式指定口径 variant(不走灰度分桶)


def _job_to_dict(job: Any) -> dict[str, Any]:
    return {
        "id": job.id,
        "run_id": job.run_id,
        "business": job.business,
        "template_code": job.template_code,
        "template_version": job.template_version,
        "status": job.status,
        "priority": job.priority,
        "trigger_source": job.trigger_source,
        "idempotency_key": job.idempotency_key,
        "current_node_instance_id": job.current_node_instance_id,
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
        "error": job.error,
        "created_at": job.created_at.isoformat() if job.created_at else None,
    }


@router.post("")
async def create_job(req: JobCreateRequest) -> dict[str, Any]:
    """创建作业(经中间件管道: 幂等/模板解析/入队)."""
    ctx = PipelineContext(
        trigger_source=req.trigger_source,
        idempotency_key=req.idempotency_key,
        template_code=req.template_code,
        input_payload=req.payload,
        priority=req.priority,
        prompt_variant_id_explicit=req.prompt_variant_id,  # M3 显式指定(中间件优先用)
    )
    try:
        await build_default_pipeline().run(ctx)
    except AbortPipeline as e:
        raise HTTPException(status_code=e.status, detail={"code": e.code, "reason": e.reason})

    if ctx.resolved_job is None:
        raise HTTPException(status_code=500, detail="作业未创建")
    job = ctx.resolved_job
    return {"job": _job_to_dict(job), "idempotent_hit": ctx.existing_job_id is not None}


@router.get("/{job_id}")
async def get_job(job_id: str) -> dict[str, Any]:
    job = await dao.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return {"job": _job_to_dict(job)}


@router.get("")
async def list_jobs(
    status: Optional[str] = Query(None),
    business: Optional[str] = Query(None),
    limit: int = Query(50, le=200),
) -> dict[str, Any]:
    from src.database.models import Job
    q = Job.select()
    if status:
        q = q.where(Job.status == status)
    if business:
        q = q.where(Job.business == business)
    q = q.order_by(Job.created_at.desc()).limit(limit)
    rows = await q.aio_execute()
    return {"jobs": [_job_to_dict(j) for j in rows], "count": len(rows)}


@router.post("/{job_id}/cancel")
async def cancel_job(job_id: str) -> dict[str, str]:
    """取消作业(标 cancelled, runner 下轮检测到则停)."""
    from src.database.models import Job
    n = await Job.update(status="cancelled").where(Job.id == job_id).aio_execute()
    if n == 0:
        raise HTTPException(status_code=404, detail="job not found")
    return {"status": "cancelled"}


@router.post("/{job_id}/resume")
async def resume_job(job_id: str) -> dict[str, Any]:
    """失败/blocked 作业恢复: 失败节点回退 pending, 状态回 queued, 让调度器重捡."""
    from src.database.models import Job, NodeInstance
    from datetime import datetime, timezone
    job = await dao.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    # gate 场景 Job 挂在 running(有 blocked 节点) etc.; 失败场景 Job=failed
    if job.status not in ("failed", "running", "blocked"):
        raise HTTPException(status_code=400, detail=f"job 状态 {job.status} 不可恢复")
    # 失败节点回退 pending(整 Job 重跑失败节点)
    await NodeInstance.update(status="pending", error=None,
                              updated_at=datetime.now(timezone.utc)).where(
        NodeInstance.job_id == job_id, NodeInstance.status.in_(["failed", "blocked"])
    ).aio_execute()
    await Job.update(status="queued", error=None,
                     updated_at=datetime.now(timezone.utc)).where(Job.id == job_id).aio_execute()
    return {"status": "queued"}


@router.get("/{job_id}/trace")
async def get_trace(job_id: str) -> dict[str, Any]:
    """执行轨迹(span 树)."""
    from src.database.models import Job, Span
    job = await dao.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    q = Span.select().where(Span.run_id == job.run_id).order_by(Span.started_at.asc())
    rows = await q.aio_execute()
    spans = [{
        "id": s.id, "parent_span_id": s.parent_span_id,
        "node_instance_id": s.node_instance_id, "kind": s.kind, "name": s.name,
        "status": s.status, "started_at": s.started_at.isoformat() if s.started_at else None,
        "finished_at": s.finished_at.isoformat() if s.finished_at else None,
        "duration_ms": s.duration_ms, "iteration": s.iteration,
        "node_snapshot": s.node_snapshot, "error": s.error,
    } for s in rows]
    return {"run_id": job.run_id, "spans": spans}


# ---- 指标聚合(口径: 供简历/运营看成功率先现/metrics) ----


@router.get("/metrics/summary")
async def job_metrics_summary(
    business: Optional[str] = Query(None),
) -> dict[str, Any]:
    """端到端履约成功率(指标①).

    口径: 以 job 入队→终态(created_at→finished_at)为一次编排跑.
    成功率 = succeeded / 所有终态(succeeded+failed+cancelled+blocked).
    running/queued/pending 视为在途, 不计入分母.
    """
    from src.database.models import Job
    from peewee import fn

    conds = []
    if business:
        conds.append(Job.business == business)

    # 按状态分组计数
    q = Job.select(Job.status, fn.Count(Job.id).alias("cnt"))
    if conds:
        q = q.where(*conds)
    q = q.group_by(Job.status)
    rows = await q.aio_execute()

    dist = {r.status: r.cnt for r in rows}
    terminal_status = {"succeeded", "failed", "cancelled", "blocked"}
    terminal = {k: v for k, v in dist.items() if k in terminal_status}
    total_terminal = sum(terminal.values()) or 0
    succeeded = terminal.get("succeeded", 0)

    return {
        "business": business,
        "status_distribution": dist,
        "terminal_total": total_terminal,
        "succeeded": succeeded,
        "success_rate": round(succeeded / total_terminal, 4) if total_terminal else None,
        "in_flight": sum(v for k, v in dist.items() if k not in terminal_status),
    }


@router.get("/metrics/latency")
async def job_metrics_latency(
    business: Optional[str] = Query(None),
    limit: int = Query(200, le=1000),
) -> dict[str, Any]:
    """编排端到端时延 P50/P95/P99(指标②).

    * 单位 ms; 仅统计已结束(succeeded)的 job, 终点=finished_at.
    * 取最近 limit 条, 算百分位分布.
    """
    from src.database.models import Job
    import statistics

    q = Job.select().where(Job.status == "succeeded", Job.finished_at.is_null(False))
    if business:
        q = q.where(Job.business == business)
    q = q.order_by(Job.created_at.desc()).limit(limit)
    rows = await q.aio_execute()

    durs = [
        int((r.finished_at - r.created_at).total_seconds() * 1000)
        for r in rows
        if r.finished_at and r.created_at
    ]

    def pct(p: float) -> Optional[int]:
        if not durs:
            return None
        idx = min(len(durs) - 1, int(p * len(durs)))
        return int(sorted(durs)[idx])

    return {
        "business": business,
        "sample_count": len(durs),
        "p50_ms": pct(0.50),
        "p95_ms": pct(0.95),
        "p99_ms": pct(0.99),
        "min_ms": min(durs) if durs else None,
        "max_ms": max(durs) if durs else None,
    }


@router.get("/metrics/governance")
async def job_metrics_governance() -> dict[str, Any]:
    """治理指标(指标③): 熔断触发率 + 失败路径分布.

    口径:
    - 熔断: 读 LeafRegistration 当前熔断态(open/half_open), 及 failure_count 累计.
    - 失败路径分布: 按节点终态(succeeded/failed/blocked)分组, 反映
      「重试 → 降级 → 终止」各层实际落点.
    """
    from src.database.models import LeafRegistration, NodeInstance
    from peewee import fn

    # 熔断
    leaves = await (LeafRegistration
                    .select(LeafRegistration.code, LeafRegistration.circuit_state,
                            LeafRegistration.failure_count)
                    .aio_execute())
    breaker = {
        "open_count": sum(1 for l in leaves if l.circuit_state == "open"),
        "half_open_count": sum(1 for l in leaves if l.circuit_state == "half_open"),
        "closed_count": sum(1 for l in leaves if l.circuit_state == "closed"),
        "total_failure_count": sum(l.failure_count or 0 for l in leaves),
        "leaves": [
            {"code": l.code, "state": l.circuit_state, "failure_count": l.failure_count}
            for l in leaves
        ],
    }

    # 失败路径分布(按节点终态)
    q = NodeInstance.select(NodeInstance.status, fn.Count(NodeInstance.id).alias("cnt")).group_by(NodeInstance.status)
    nrows = await q.aio_execute()
    node_dist = {r.status: r.cnt for r in nrows}

    return {
        "breaker": breaker,
        "node_status_distribution": node_dist,
    }


@router.get("/metrics/idempotency")
async def job_metrics_idempotency() -> dict[str, Any]:
    """幂等与状态安全(指标④) 快照.

    口径(读真实埋点, 非虚构):
    - idem_replay_count: span node_snapshot 含 idem_replay 的数量
      = handler checkpoint 命中回放(幂等键档住的重复副作用次数).
    - crash_recovery_count: name='crash_recovery' 的 span 数量
      = reset_running_nodes 回退 running 节点(崩溃后补跑)的次数.
    这些都是有真实埋点支撑的可统计值, 由运营跑数据后回填百分比.
    """
    from src.database.models import NodeInstance, Span
    from peewee import fn

    # 幂等命中(handler 回放标记)
    idem = await (Span
        .select(fn.Count(Span.id).alias("cnt"))
        .where(Span.node_snapshot.contains("idem_replay"))
        .aio_execute())
    idem_replay_count = next((r.cnt for r in idem), 0)

    # 崩溃恢复标记
    crash = await (Span
        .select(fn.Count(Span.id).alias("cnt"))
        .where(Span.name == "crash_recovery")
        .aio_execute())
    crash_recovery_count = next((r.cnt for r in crash), 0)

    # 重试/降级产生的节点(供参照: 有父或 attempt>0)
    q = NodeInstance.select().where(
        NodeInstance.parent_node_instance_id.is_null(False) |
        (NodeInstance.attempt > 0),
    )
    retry_nodes = await q.aio_execute()
    total_retry = len(retry_nodes)
    retry_succeeded = sum(1 for n in retry_nodes if n.status == "succeeded")

    return {
        "idem_replay_count": idem_replay_count,
        "crash_recovery_count": crash_recovery_count,
        "retry_total": total_retry,
        "retry_succeeded": retry_succeeded,
        "retry_success_rate": round(retry_succeeded / total_retry, 4) if total_retry else None,
    }
