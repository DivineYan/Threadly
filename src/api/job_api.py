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
    if job.status not in ("failed", "running"):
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
