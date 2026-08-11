"""Engine DAO: Job/NodeInstance/Artefact/Span 的数据访问(给 WorkflowRunner/JobManager 用).

peewee-async 1.x API: aio_get_or_none / aio_create / aio_save / query.aio_execute().
乐观锁占节点用 NodeInstance.update().where(status='pending').aio_execute() 返回 affected rows.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional, Sequence

from src.database.models import Artefact, Job, NodeInstance, Span, WorkflowTemplate
from src.utils import generate_id

# ---- Job ----

async def fetch_queued_jobs(limit: int = 20) -> Sequence[Job]:
    """拉待执行作业(按 priority 升序, M1 数字小优先)."""
    q = (
        Job.select()
        .where(Job.status == "queued")
        .order_by(Job.priority.asc(), Job.created_at.asc())
        .limit(limit)
    )
    return await q.aio_execute()


async def claim_job(job_id: str) -> int:
    """乐观锁占作业: queued→running. 返回 affected rows(1=抢到)."""
    now = datetime.now(timezone.utc)
    q = (
        Job.update(status="running", started_at=now, updated_at=now)
        .where(Job.id == job_id, Job.status == "queued")
    )
    return await q.aio_execute()


async def finish_job(job_id: str, status: str, error: Optional[str] = None) -> None:
    now = datetime.now(timezone.utc)
    await (
        Job.update(
            status=status, finished_at=now, updated_at=now,
            error=error,
        ).where(Job.id == job_id).aio_execute()
    )


async def get_job(job_id: str) -> Optional[Job]:
    return await Job.aio_get_or_none(Job.id == job_id)


async def get_job_by_run(run_id: str) -> Optional[Job]:
    return await Job.aio_get_or_none(Job.run_id == run_id)


async def find_job_by_idempotency_key(key: str) -> Optional[Job]:
    return await Job.aio_get_or_none(Job.idempotency_key == key)


# ---- WorkflowTemplate ----

async def get_active_template(template_code: str) -> Optional[WorkflowTemplate]:
    """加载模板. 注: Job 已绑 template_version, M2 起应按版本取; M1 取 active."""
    return await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == template_code)


# ---- NodeInstance ----

async def create_node_instance(
    job_id: str,
    node_id: str,
    kind: str,
    *,
    attempt: int = 0,
    iteration: Optional[int] = None,
    parent_node_instance_id: Optional[str] = None,
    in_artefact_refs: Optional[list[str]] = None,
    leaf_ref: Optional[str] = None,
    leaf_action: Optional[str] = None,
    status: str = "pending",
) -> NodeInstance:
    return await NodeInstance.aio_create(
        id=generate_id("ni_"),
        job_id=job_id,
        node_id=node_id,
        kind=kind,
        status=status,
        attempt=attempt,
        iteration=iteration,
        parent_node_instance_id=parent_node_instance_id,
        in_artefact_refs=in_artefact_refs,
        leaf_ref=leaf_ref,
        leaf_action=leaf_action,
    )


async def fetch_runnable_nodes(job_id: str) -> Sequence[NodeInstance]:
    """拉该 Job 下 pending 的节点(该跑了)."""
    q = NodeInstance.select().where(
        NodeInstance.job_id == job_id,
        NodeInstance.status == "pending",
    ).order_by(NodeInstance.created_at.asc())
    return await q.aio_execute()


async def claim_node_instance(ni_id: str) -> int:
    """乐观锁占节点: pending→running. 返回 affected rows(1=抢到). 防 M2 多 worker 重复跑."""
    now = datetime.now(timezone.utc)
    q = (
        NodeInstance.update(status="running", started_at=now, updated_at=now)
        .where(NodeInstance.id == ni_id, NodeInstance.status == "pending")
    )
    return await q.aio_execute()


async def finish_node_instance(
    ni_id: str,
    status: str,
    *,
    out_artefact_ref: Optional[str] = None,
    checkpoint_data: Optional[dict[str, Any]] = None,
    error: Optional[str] = None,
    duration_ms: Optional[int] = None,
) -> None:
    now = datetime.now(timezone.utc)
    await (
        NodeInstance.update(
            status=status,
            out_artefact_ref=out_artefact_ref,
            checkpoint_data=checkpoint_data,
            error=error,
            duration_ms=duration_ms,
            finished_at=now,
            updated_at=now,
        ).where(NodeInstance.id == ni_id).aio_execute()
    )


async def get_node_instance(ni_id: str) -> Optional[NodeInstance]:
    return await NodeInstance.aio_get_or_none(NodeInstance.id == ni_id)


async def get_nodes_for_job(job_id: str) -> Sequence[NodeInstance]:
    q = NodeInstance.select().where(NodeInstance.job_id == job_id)
    return await q.aio_execute()


async def reset_running_nodes(job_id: str) -> int:
    """崩溃恢复(②B): 把 Job 下 status=running 的节点回退为 pending, 让调度器重捡.
    返回回退条数."""
    q = (
        NodeInstance.update(status="pending", updated_at=datetime.now(timezone.utc))
        .where(NodeInstance.job_id == job_id, NodeInstance.status == "running")
    )
    return await q.aio_execute()


async def update_job_checkpoint(job_id: str, current_ni_id: Optional[str]) -> None:
    await (
        Job.update(current_node_instance_id=current_ni_id,
                   updated_at=datetime.now(timezone.utc))
        .where(Job.id == job_id).aio_execute()
    )


async def set_job_blocked(job_id: str, reason: Optional[str] = None) -> None:
    """人在环中 gate: Job 挂起等审批."""
    await (
        Job.update(status="running", extra=({"blocked_reason": reason} if reason else None),
                   updated_at=datetime.now(timezone.utc))
        .where(Job.id == job_id).aio_execute()
    )


# ---- Artefact ----

async def put_artefact(
    job_id: str,
    node_instance_id: str,
    node_id: str,
    kind: str,
    *,
    payload: Optional[dict[str, Any]] = None,
    url: Optional[str] = None,
    content_type: str = "application/json",
) -> str:
    ref = generate_id("art_")
    storage = "inline" if payload is not None else "blob_url"
    await Artefact.aio_create(
        ref=ref,
        job_id=job_id,
        node_instance_id=node_instance_id,
        node_id=node_id,
        kind=kind,
        storage=storage,
        payload=payload,
        url=url,
        content_type=content_type,
    )
    return ref


async def get_artefact(ref: str) -> Optional[Artefact]:
    return await Artefact.aio_get_or_none(Artefact.ref == ref)


async def resolve_artefacts(refs: list[str]) -> list[dict[str, Any]]:
    """把 ref 列表解析成 payload 列表(handler 消费)."""
    if not refs:
        return []
    q = Artefact.select().where(Artefact.ref.in_(refs))
    rows = await q.aio_execute()
    by_ref = {r.ref: r for r in rows}
    return [
        {"ref": r, "kind": by_ref[r].kind, "payload": by_ref[r].payload, "url": by_ref[r].url}
        for r in refs if r in by_ref
    ]


# ---- Span (fire-and-forget 由上层 SpanRecorder 管, 这里给裸写接口) ----

async def write_span(
    run_id: str,
    parent_span_id: Optional[str],
    name: str,
    kind: str,
    status: str,
    *,
    node_instance_id: Optional[str] = None,
    started_at: Optional[datetime] = None,
    finished_at: Optional[datetime] = None,
    duration_ms: Optional[int] = None,
    node_snapshot: Optional[dict[str, Any]] = None,
    iteration: Optional[int] = None,
    error: Optional[str] = None,
) -> str:
    span_id = generate_id("sp_")
    await Span.aio_create(
        id=span_id,
        run_id=run_id,
        parent_span_id=parent_span_id,
        node_instance_id=node_instance_id,
        kind=kind,
        name=name,
        status=status,
        started_at=started_at or datetime.now(timezone.utc),
        finished_at=finished_at,
        duration_ms=duration_ms,
        node_snapshot=node_snapshot,
        iteration=iteration,
        error=error,
    )
    return span_id


__all__ = [
    "fetch_queued_jobs", "claim_job", "finish_job", "get_job", "get_job_by_run",
    "find_job_by_idempotency_key", "get_active_template",
    "create_node_instance", "fetch_runnable_nodes", "claim_node_instance",
    "finish_node_instance", "get_node_instance", "get_nodes_for_job",
    "reset_running_nodes", "update_job_checkpoint", "set_job_blocked",
    "put_artefact", "get_artefact", "resolve_artefacts",
    "write_span",
]
