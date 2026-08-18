"""Engine DAO: Job/NodeInstance/Artefact/Span 的数据访问(给 WorkflowRunner/JobManager 用).

peewee-async 1.x API: aio_get_or_none / aio_create / aio_save / query.aio_execute().
乐观锁占节点用 NodeInstance.update().where(status='pending').aio_execute() 返回 affected rows.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator
from typing import Any, Optional, Sequence
from psycopg2.extras import Json

from src.database.models import (
    Artefact,
    Job,
    NodeInstance,
    OrderSnapshot,
    Span,
    WorkflowTemplate,
)
from src.database import get_ops_database
from src.utils import generate_id

# ---- Job ----


@dataclass(frozen=True)
class RecoveryResult:
    requeued: int
    failed: int
    reset_nodes: int


@dataclass(frozen=True)
class FencedNodeCompletion:
    """Committed result of one lease-fenced node completion statement."""

    out_artefact_ref: Optional[str]
    created_node_ids: tuple[str, ...]
    created_nodes: tuple[dict[str, Any], ...] = ()
    out_artefact: Optional[dict[str, Any]] = None


@dataclass(frozen=True)
class RuntimePreparation:
    """Committed node snapshot prepared under an owned Job lease."""

    recovered: int
    nodes: tuple[NodeInstance, ...]


@asynccontextmanager
async def owned_job_transaction(job_id: str, worker_id: str) -> AsyncIterator[bool]:
    """Fence orchestration writes by locking a currently owned Job row."""
    async def fetch_owned(database, cursor):  # noqa: ARG001
        return await cursor.fetchone() is not None

    database = get_ops_database()
    async with database.aio_atomic():
        owned = await database.aio_execute_sql(
            """
            SELECT 1 FROM job
            WHERE id = %s AND status = 'running' AND worker_id = %s
              AND lease_until >= NOW()
            FOR UPDATE
            """,
            (job_id, worker_id),
            fetch_results=fetch_owned,
        )
        yield owned


@asynccontextmanager
async def owned_runtime_preparation(
    job_id: str, worker_id: str
) -> AsyncIterator[Optional[RuntimePreparation]]:
    """Fence, reset stale running nodes, and load the committed runtime snapshot once."""
    async def fetch_preparation(database, cursor):  # noqa: ARG001
        rows = await cursor.fetchall()
        if not rows:
            return None
        columns = [column.name for column in cursor.description]
        recovered = int(rows[0][0])
        nodes = []
        for row in rows:
            values = dict(zip(columns, row))
            values.pop("recovered")
            if values["id"] is not None:
                nodes.append(NodeInstance(**values))
        return RuntimePreparation(recovered=recovered, nodes=tuple(nodes))

    database = get_ops_database()
    async with database.aio_atomic():
        prepared = await database.aio_execute_sql(
            """
            WITH owned_lock AS MATERIALIZED (
                SELECT id, lease_until FROM job
                WHERE id = %s AND status = 'running' AND worker_id = %s
                FOR UPDATE
            ), owned AS MATERIALIZED (
                SELECT id FROM owned_lock WHERE lease_until >= clock_timestamp()
            ), reset AS (
                UPDATE node_instance AS n
                SET status = 'pending', updated_at = NOW()
                WHERE n.job_id IN (SELECT id FROM owned) AND n.status = 'running'
                RETURNING n.*
            ), unchanged AS (
                SELECT n.* FROM node_instance AS n
                WHERE n.job_id IN (SELECT id FROM owned) AND n.status <> 'running'
            ), all_nodes AS (
                SELECT * FROM reset
                UNION ALL
                SELECT * FROM unchanged
            )
            SELECT (SELECT COUNT(*) FROM reset)::integer AS recovered, all_nodes.*
            FROM owned
            LEFT JOIN all_nodes ON TRUE
            """,
            (job_id, worker_id),
            fetch_results=fetch_preparation,
        )
        yield prepared

async def claim_queued_jobs(
    worker_id: str,
    limit: int,
    lease_seconds: int,
) -> list[Job]:
    """Atomically claim eligible jobs for one worker."""
    if limit <= 0:
        return []

    async def fetch_rows(database, cursor):  # noqa: ARG001
        rows = await cursor.fetchall()
        columns = [column.name for column in cursor.description]
        return [Job(**dict(zip(columns, row))) for row in rows]

    database = get_ops_database()
    jobs = await database.aio_execute_sql(
        """
        WITH candidates AS (
            SELECT id
            FROM job
            WHERE status = 'queued' AND available_at <= NOW()
            ORDER BY priority ASC, created_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT %s
        )
        UPDATE job AS j
        SET status = 'running',
            worker_id = %s,
            heartbeat_at = NOW(),
            lease_until = NOW() + (%s * INTERVAL '1 second'),
            started_at = COALESCE(j.started_at, NOW()),
            updated_at = NOW(),
            attempt = j.attempt + 1
        FROM candidates
        WHERE j.id = candidates.id
        RETURNING j.*
        """,
        (limit, worker_id, lease_seconds),
        fetch_results=fetch_rows,
    )
    return sorted(jobs, key=lambda job: (job.priority, job.created_at))


async def renew_job_lease(job_id: str, worker_id: str, lease_seconds: int) -> bool:
    """Renew only an unexpired lease still owned by the same worker."""
    async def fetch_count(database, cursor):  # noqa: ARG001
        return cursor.rowcount

    updated = await get_ops_database().aio_execute_sql(
        """
        UPDATE job
        SET heartbeat_at = NOW(), lease_until = NOW() + (%s * INTERVAL '1 second'),
            updated_at = NOW()
        WHERE id = %s AND status = 'running' AND worker_id = %s
          AND lease_until >= NOW()
        """,
        (lease_seconds, job_id, worker_id),
        fetch_results=fetch_count,
    )
    return updated == 1


async def recover_expired_jobs(max_attempts: int, limit: int = 100) -> RecoveryResult:
    """Recover expired running Jobs in one PostgreSQL statement."""
    async def fetch_result(database, cursor):  # noqa: ARG001
        row = await cursor.fetchone()
        return RecoveryResult(*row)

    database = get_ops_database()
    return await database.aio_execute_sql(
        """
        WITH candidates AS MATERIALIZED (
            SELECT id, attempt
            FROM job
            WHERE status = 'running' AND lease_until < NOW()
            ORDER BY lease_until ASC
            FOR UPDATE SKIP LOCKED
            LIMIT %s
        ),
        requeued AS (
            UPDATE job AS j
            SET status = 'queued', worker_id = NULL, lease_until = NULL,
                heartbeat_at = NULL, available_at = NOW(), updated_at = NOW(), error = NULL
            FROM candidates AS c
            WHERE j.id = c.id AND c.attempt < %s
            RETURNING j.id
        ),
        failed AS (
            UPDATE job AS j
            SET status = 'failed', worker_id = NULL, lease_until = NULL,
                heartbeat_at = NULL, finished_at = NOW(), updated_at = NOW(),
                error = 'job lease expired after maximum attempts'
            FROM candidates AS c
            WHERE j.id = c.id AND c.attempt >= %s
            RETURNING j.id
        ),
        reset_nodes AS (
            UPDATE node_instance AS n
            SET status = 'pending', updated_at = NOW()
            WHERE n.job_id IN (SELECT id FROM requeued) AND n.status = 'running'
            RETURNING n.id
        ),
        fail_nodes AS (
            UPDATE node_instance AS n
            SET status = 'failed', finished_at = NOW(), updated_at = NOW(),
                error = COALESCE(n.error, 'job lease expired after maximum attempts')
            WHERE n.job_id IN (SELECT id FROM failed) AND n.status = 'running'
            RETURNING n.id
        )
        SELECT
            (SELECT COUNT(*) FROM requeued),
            (SELECT COUNT(*) FROM failed),
            (SELECT COUNT(*) FROM reset_nodes)
        """,
        (limit, max_attempts, max_attempts),
        fetch_results=fetch_result,
    )


async def create_job_with_input(
    *,
    job_fields: dict[str, Any],
    input_payload: Optional[dict[str, Any]],
) -> tuple[Job, bool]:
    """Create Job and input artefact atomically; return existing Job on idem conflict."""
    database = get_ops_database()
    idempotency_key = job_fields.get("idempotency_key")
    if idempotency_key is None:
        async with database.aio_atomic():
            job = await Job.aio_create(**job_fields)
            if input_payload is not None:
                input_ref = await put_artefact(
                    job_id=job.id,
                    node_instance_id="",
                    node_id="__input__",
                    kind="input",
                    payload=input_payload,
                )
                await Job.update(input_artefact_ref=input_ref).where(Job.id == job.id).aio_execute()
                job.input_artefact_ref = input_ref
            return job, False

    async def fetch_job(database, cursor):  # noqa: ARG001
        row = await cursor.fetchone()
        if row is None:
            return None
        columns = [column.name for column in cursor.description]
        return Job(**dict(zip(columns, row)))

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    input_ref = generate_id("art_") if input_payload is not None else None
    async with database.aio_atomic():
        job = await database.aio_execute_sql(
            """
            WITH created AS (
                INSERT INTO job (
                    id, run_id, business, template_code, template_version, status,
                    priority, trigger_source, trigger_ref, idempotency_key, extra,
                    input_artefact_ref, created_at, updated_at, available_at, attempt
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, 0
                )
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING *
            ), input_artefact AS (
                INSERT INTO artefact (
                    ref, job_id, node_instance_id, node_id, kind, storage,
                    payload, url, content_type, created_at, updated_at
                )
                SELECT %s, created.id, '', '__input__', 'input', 'inline',
                       %s, NULL, 'application/json', NOW(), NOW()
                FROM created
                WHERE %s
            )
            SELECT * FROM created
            """,
            (
                job_fields["id"],
                job_fields["run_id"],
                job_fields["business"],
                job_fields["template_code"],
                job_fields["template_version"],
                job_fields["status"],
                job_fields["priority"],
                job_fields["trigger_source"],
                job_fields.get("trigger_ref"),
                idempotency_key,
                Json(job_fields["extra"]) if job_fields.get("extra") is not None else None,
                input_ref,
                now,
                now,
                now,
                input_ref,
                Json(input_payload) if input_payload is not None else None,
                input_payload is not None,
            ),
            fetch_results=fetch_job,
        )
        if job is None:
            existing = await find_job_by_idempotency_key(idempotency_key)
            if existing is None:
                raise RuntimeError("idempotency conflict did not return an existing Job")
            return existing, True
        return job, False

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


async def finish_owned_job(
    job_id: str,
    worker_id: str,
    status: str,
    error: Optional[str] = None,
) -> bool:
    """Write a terminal state only while the caller still owns the Job."""
    async def fetch_count(database, cursor):  # noqa: ARG001
        return cursor.rowcount

    updated = await get_ops_database().aio_execute_sql(
        """
        UPDATE job
        SET status = %s, finished_at = NOW(), updated_at = NOW(), error = %s,
            worker_id = NULL, lease_until = NULL, heartbeat_at = NULL
        WHERE id = %s AND status = 'running' AND worker_id = %s
          AND lease_until >= NOW()
        """,
        (status, error, job_id, worker_id),
        fetch_results=fetch_count,
    )
    return updated == 1


async def get_job(job_id: str) -> Optional[Job]:
    return await Job.aio_get_or_none(Job.id == job_id)


async def get_job_by_run(run_id: str) -> Optional[Job]:
    return await Job.aio_get_or_none(Job.run_id == run_id)


async def find_job_by_idempotency_key(key: str) -> Optional[Job]:
    return await Job.aio_get_or_none(Job.idempotency_key == key)


# ---- WorkflowTemplate ----

async def get_active_template(template_code: str) -> Optional[WorkflowTemplate]:
    """加载 active 模板(入队/解析用, 绑定 version 到 Job). 取当前指针指向的版本."""
    return await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == template_code)


async def get_template_by_version(
    template_code: str, version: int
) -> Optional[WorkflowTemplate]:
    """按 code+version 取不可变快照(M6). Worker 执行用: 读 Job 入队时绑定的 version,
    与 active 切换解耦, 模板发布不影响执行中 Job."""
    return await WorkflowTemplate.aio_get_or_none(
        (WorkflowTemplate.code == template_code)
        & (WorkflowTemplate.version == version)
    )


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


async def claim_owned_node(job_id: str, worker_id: str, node_instance_id: str) -> bool:
    """Atomically claim a pending node and checkpoint it for the current lease owner."""
    async def fetch_claimed(database, cursor):  # noqa: ARG001
        return await cursor.fetchone() is not None

    return await get_ops_database().aio_execute_sql(
        """
        WITH owned AS MATERIALIZED (
            SELECT id FROM job
            WHERE id = %s AND status = 'running' AND worker_id = %s
              AND lease_until >= NOW()
            FOR UPDATE
        ), claimed AS (
            UPDATE node_instance AS n
            SET status = 'running', started_at = NOW(), updated_at = NOW()
            WHERE n.id = %s AND n.job_id IN (SELECT id FROM owned)
              AND n.status = 'pending'
            RETURNING n.id, n.job_id
        )
        UPDATE job AS j
        SET current_node_instance_id = c.id, updated_at = NOW()
        FROM claimed AS c
        WHERE j.id = c.job_id
        RETURNING j.id
        """,
        (job_id, worker_id, node_instance_id),
        fetch_results=fetch_claimed,
    )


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


async def complete_owned_node(
    job_id: str,
    worker_id: str,
    node_instance_id: str,
    *,
    status: str,
    out_artefact_kind: Optional[str] = None,
    out_artefact_payload: Optional[dict[str, Any]] = None,
    out_artefact_url: Optional[str] = None,
    checkpoint_data: Optional[dict[str, Any]] = None,
    error: Optional[str] = None,
    duration_ms: Optional[int] = None,
    downstream: Sequence[dict[str, Any]] = (),
) -> Optional[FencedNodeCompletion]:
    """Lock a valid lease, then complete against a fresh Read Committed snapshot."""
    async def fetch_owned(database, cursor):  # noqa: ARG001
        return await cursor.fetchone() is not None

    database = get_ops_database()
    async with database.aio_atomic():
        owned = await database.aio_execute_sql(
            """
            WITH locked AS MATERIALIZED (
                SELECT id, lease_until FROM job
                WHERE id = %s AND status = 'running' AND worker_id = %s
                FOR UPDATE
            )
            SELECT id FROM locked WHERE lease_until >= clock_timestamp()
            """,
            (job_id, worker_id),
            fetch_results=fetch_owned,
        )
        if not owned:
            return None
        return await _complete_owned_node_after_lock(
            job_id,
            worker_id,
            node_instance_id,
            status=status,
            out_artefact_kind=out_artefact_kind,
            out_artefact_payload=out_artefact_payload,
            out_artefact_url=out_artefact_url,
            checkpoint_data=checkpoint_data,
            error=error,
            duration_ms=duration_ms,
            downstream=downstream,
        )


async def _complete_owned_node_after_lock(
    job_id: str,
    worker_id: str,
    node_instance_id: str,
    *,
    status: str,
    out_artefact_kind: Optional[str] = None,
    out_artefact_payload: Optional[dict[str, Any]] = None,
    out_artefact_url: Optional[str] = None,
    checkpoint_data: Optional[dict[str, Any]] = None,
    error: Optional[str] = None,
    duration_ms: Optional[int] = None,
    downstream: Sequence[dict[str, Any]] = (),
) -> Optional[FencedNodeCompletion]:
    """Atomically fence, persist a node result, and create now-runnable children.

    The Job row lock is the serialization point for concurrent parent completions.
    A stale owner returns ``None`` without making any visible write.
    """
    prepared_downstream = [
        {
            "id": item.get("id") or generate_id("ni_"),
            "node_id": item["node_id"],
            "kind": item["kind"],
            "leaf_ref": item.get("leaf_ref"),
            "leaf_action": item.get("leaf_action"),
            "parent_node_ids": item["parent_node_ids"],
        }
        for item in downstream
    ]
    has_output = bool(out_artefact_kind)
    out_ref = generate_id("art_") if has_output else None

    async def fetch_completion(database, cursor):  # noqa: ARG001
        row = await cursor.fetchone()
        if row is None:
            return None
        out_artefact = row[0]
        return FencedNodeCompletion(
            out_artefact_ref=out_artefact["ref"] if out_artefact else None,
            created_node_ids=tuple(item["id"] for item in (row[1] or ())),
            created_nodes=tuple(row[1] or ()),
            out_artefact=out_artefact,
        )

    return await get_ops_database().aio_execute_sql(
        """
        WITH owned AS MATERIALIZED (
            SELECT id FROM job
            WHERE id = %s AND status = 'running' AND worker_id = %s
              AND lease_until >= clock_timestamp()
        ), target_node AS MATERIALIZED (
            SELECT n.id, n.job_id, n.node_id, n.attempt
            FROM node_instance AS n
            JOIN owned AS o ON o.id = n.job_id
            WHERE n.id = %s AND n.status = 'running'
        ), artefact AS (
            INSERT INTO artefact (
                ref, job_id, node_instance_id, node_id, kind, storage,
                payload, url, content_type, created_at, updated_at
            )
            SELECT %s, target_node.job_id, %s, target_node.node_id, %s, %s, %s, %s, %s, NOW(), NOW()
            FROM target_node
            WHERE %s
            RETURNING ref, kind, payload, url
        ), finished AS (
            UPDATE node_instance AS n
            SET status = %s,
                out_artefact_ref = (SELECT ref FROM artefact),
                checkpoint_data = %s,
                error = %s,
                duration_ms = %s,
                finished_at = NOW(),
                updated_at = NOW()
            FROM owned AS o
            WHERE n.id = %s AND n.job_id = o.id AND n.status = 'running'
            RETURNING n.id, n.job_id
        ), checkpoint AS (
            UPDATE job AS j
            SET current_node_instance_id = f.id, updated_at = NOW()
            FROM finished AS f
            WHERE j.id = f.job_id
            RETURNING j.id
        ), requested AS (
            SELECT DISTINCT ON (item.node_id)
                item.id, item.node_id, item.kind, item.leaf_ref, item.leaf_action,
                item.parent_node_ids
            FROM jsonb_to_recordset(%s::jsonb) AS item(
                id text, node_id text, kind text, leaf_ref text, leaf_action text,
                parent_node_ids jsonb
            )
            ORDER BY item.node_id
        ), created AS (
            INSERT INTO node_instance (
                id, job_id, node_id, kind, status, attempt, in_artefact_refs,
                leaf_ref, leaf_action, created_at, updated_at
            )
            SELECT requested.id, checkpoint.id, requested.node_id, requested.kind,
                   'pending', 0, COALESCE(parents.refs, '[]'::jsonb),
                   requested.leaf_ref, requested.leaf_action, NOW(), NOW()
            FROM requested
            CROSS JOIN checkpoint
            CROSS JOIN LATERAL (
                SELECT
                    bool_and(
                        CASE WHEN latest.id = (SELECT id FROM target_node)
                                   AND latest.attempt = (SELECT attempt FROM target_node)
                             THEN %s = 'succeeded'
                             ELSE latest.status = 'succeeded'
                        END
                    ) AS all_succeeded,
                    jsonb_agg(
                        CASE WHEN latest.id = (SELECT id FROM target_node)
                                   AND latest.attempt = (SELECT attempt FROM target_node)
                             THEN (SELECT ref FROM artefact)
                             ELSE latest.out_artefact_ref
                        END ORDER BY parent.ord
                    ) FILTER (
                        WHERE CASE WHEN latest.id = (SELECT id FROM target_node)
                                       AND latest.attempt = (SELECT attempt FROM target_node)
                                   THEN (SELECT ref FROM artefact)
                                   ELSE latest.out_artefact_ref
                              END IS NOT NULL
                    ) AS refs
                FROM jsonb_array_elements_text(requested.parent_node_ids)
                     WITH ORDINALITY AS parent(node_id, ord)
                LEFT JOIN LATERAL (
                    SELECT prior.id, prior.attempt, prior.status, prior.out_artefact_ref
                    FROM node_instance AS prior
                    WHERE prior.job_id = checkpoint.id AND prior.node_id = parent.node_id
                    ORDER BY prior.attempt DESC, prior.created_at DESC
                    LIMIT 1
                ) AS latest ON TRUE
            ) AS parents
            WHERE parents.all_succeeded IS TRUE
              AND NOT EXISTS (
                  SELECT 1 FROM node_instance AS existing
                  WHERE existing.job_id = checkpoint.id
                    AND existing.node_id = requested.node_id
                    AND existing.attempt = 0
              )
            RETURNING id, node_id, kind, status, attempt, iteration,
                      in_artefact_refs, leaf_ref, leaf_action
        )
        SELECT
            (SELECT jsonb_build_object(
                'ref', ref, 'kind', kind, 'payload', payload, 'url', url
            ) FROM artefact) AS out_artefact,
            COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'id', id, 'node_id', node_id, 'kind', kind, 'status', status,
                    'attempt', attempt, 'iteration', iteration,
                    'in_artefact_refs', in_artefact_refs,
                    'leaf_ref', leaf_ref, 'leaf_action', leaf_action
                )) FROM created
            ), '[]'::jsonb) AS created_nodes
        FROM checkpoint
        """,
        (
            job_id,
            worker_id,
            node_instance_id,
            out_ref,
            node_instance_id,
            out_artefact_kind,
            "inline" if out_artefact_payload is not None else "blob_url",
            Json(out_artefact_payload) if out_artefact_payload is not None else None,
            out_artefact_url,
            "application/json",
            has_output,
            status,
            Json(checkpoint_data) if checkpoint_data is not None else None,
            error,
            duration_ms,
            node_instance_id,
            Json(prepared_downstream),
            # The caller has already locked the Job in this transaction. This
            # second statement gets a fresh Read Committed snapshot, so parents
            # completed while the caller waited for that lock are visible.
            status,
        ),
        fetch_results=fetch_completion,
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
        Job.update(status="blocked", extra=({"blocked_reason": reason} if reason else None),
                   worker_id=None, lease_until=None, heartbeat_at=None,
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


# ---- Order ingestion ----

async def insert_ingestion_event(
    event_id: str,
    topic: str,
    partition: int,
    offset: int,
) -> bool:
    """Insert one inbox row, returning False for an already-seen event/position."""

    async def fetch_inserted(database, cursor):  # noqa: ARG001
        return await cursor.fetchone() is not None

    return await get_ops_database().aio_execute_sql(
        """
        INSERT INTO ingestion_event (event_id, topic, "partition", "offset", processed_at,
                                     created_at, updated_at)
        VALUES (%s, %s, %s, %s, NOW(), NOW(), NOW())
        ON CONFLICT DO NOTHING
        RETURNING id
        """,
        (event_id, topic, partition, offset),
        fetch_results=fetch_inserted,
    )


async def insert_ingestion_events(
    rows: Sequence[tuple[str, str, int, int]],
) -> list[tuple[str, str, int, int]]:
    """Insert inbox rows in one statement and return the rows actually inserted."""
    if not rows:
        return []

    async def fetch_inserted(database, cursor):  # noqa: ARG001
        return [
            (str(row[0]), str(row[1]), int(row[2]), int(row[3]))
            for row in await cursor.fetchall()
        ]

    event_ids, topics, partitions, offsets = zip(*rows)
    return await get_ops_database().aio_execute_sql(
        """
        INSERT INTO ingestion_event (event_id, topic, "partition", "offset", processed_at,
                                     created_at, updated_at)
        SELECT event_id, topic, partition, incoming."offset", NOW(), NOW(), NOW()
        FROM UNNEST(%s::text[], %s::text[], %s::integer[], %s::bigint[])
             AS incoming(event_id, topic, partition, "offset")
        ON CONFLICT DO NOTHING
        RETURNING event_id, topic, "partition", "offset"
        """,
        (list(event_ids), list(topics), list(partitions), list(offsets)),
        fetch_results=fetch_inserted,
    )


async def insert_order_snapshot(
    *,
    snapshot_id: str,
    platform: str,
    shop_id: str,
    batch_id: str,
    expected_count: int,
    deadline_at: datetime,
) -> bool:
    """Create a receiving manifest unless the scoped batch already exists."""

    async def fetch_inserted(database, cursor):  # noqa: ARG001
        return await cursor.fetchone() is not None

    return await get_ops_database().aio_execute_sql(
        """
        INSERT INTO order_snapshot (
            id, platform, shop_id, batch_id, expected_count, received_count,
            deadline_at, status, created_at, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, 0, %s, 'RECEIVING', NOW(), NOW())
        ON CONFLICT (platform, shop_id, batch_id) DO NOTHING
        RETURNING id
        """,
        (snapshot_id, platform, shop_id, batch_id, expected_count, deadline_at),
        fetch_results=fetch_inserted,
    )


async def lock_order_snapshot(
    platform: str,
    shop_id: str,
    batch_id: str,
) -> Optional[OrderSnapshot]:
    """Load and lock a scoped manifest for an ingestion state transition."""

    async def fetch_snapshot(database, cursor):  # noqa: ARG001
        row = await cursor.fetchone()
        if row is None:
            return None
        columns = [column.name for column in cursor.description]
        return OrderSnapshot(**dict(zip(columns, row)))

    return await get_ops_database().aio_execute_sql(
        """
        SELECT * FROM order_snapshot
        WHERE platform = %s AND shop_id = %s AND batch_id = %s
        FOR UPDATE
        """,
        (platform, shop_id, batch_id),
        fetch_results=fetch_snapshot,
    )


async def insert_order_snapshot_line(
    *, snapshot_id: str, line_no: int, order_id: str, payload: dict[str, Any]
) -> bool:
    """Stage a unique line, deduplicating both line and order identities."""

    async def fetch_inserted(database, cursor):  # noqa: ARG001
        return await cursor.fetchone() is not None

    return await get_ops_database().aio_execute_sql(
        """
        INSERT INTO order_snapshot_line (
            snapshot_id, line_no, order_id, payload, created_at, updated_at
        )
        VALUES (%s, %s, %s, %s, NOW(), NOW())
        ON CONFLICT DO NOTHING
        RETURNING id
        """,
        (snapshot_id, line_no, order_id, Json(payload)),
        fetch_results=fetch_inserted,
    )


async def insert_order_snapshot_lines(
    *, snapshot_id: str, lines: Sequence[tuple[int, str, dict[str, Any]]]
) -> int:
    """Stage unique lines in one statement and return the inserted line count."""
    if not lines:
        return 0

    async def fetch_count(database, cursor):  # noqa: ARG001
        return len(await cursor.fetchall())

    payload = [
        {"line_no": line_no, "order_id": order_id, "payload": value}
        for line_no, order_id, value in lines
    ]
    return await get_ops_database().aio_execute_sql(
        """
        INSERT INTO order_snapshot_line (
            snapshot_id, line_no, order_id, payload, created_at, updated_at
        )
        SELECT %s, incoming.line_no, incoming.order_id, incoming.payload, NOW(), NOW()
        FROM jsonb_to_recordset(%s::jsonb)
             AS incoming(line_no integer, order_id text, payload jsonb)
        ON CONFLICT DO NOTHING
        RETURNING id
        """,
        (snapshot_id, Json(payload)),
        fetch_results=fetch_count,
    )


async def increment_snapshot_received_count(snapshot_id: str) -> None:
    await increment_snapshot_received_count_by(snapshot_id, 1)


async def increment_snapshot_received_count_by(snapshot_id: str, count: int) -> None:
    await get_ops_database().aio_execute_sql(
        """
        UPDATE order_snapshot
        SET received_count = received_count + %s, updated_at = NOW()
        WHERE id = %s
        """,
        (count, snapshot_id),
    )


async def read_order_snapshot_lines(snapshot_id: str) -> list[dict[str, Any]]:
    """Read the persisted canonical checksum inputs in line-number order."""

    async def fetch_lines(database, cursor):  # noqa: ARG001
        rows = await cursor.fetchall()
        return [
            {"line_no": row[0], "order_id": row[1], "payload": row[2]}
            for row in rows
        ]

    return await get_ops_database().aio_execute_sql(
        """
        SELECT line_no, order_id, payload
        FROM order_snapshot_line
        WHERE snapshot_id = %s
        ORDER BY line_no ASC
        """,
        (snapshot_id,),
        fetch_results=fetch_lines,
    )


async def set_snapshot_verifying(snapshot_id: str) -> None:
    await get_ops_database().aio_execute_sql(
        """
        UPDATE order_snapshot SET status = 'VERIFYING', updated_at = NOW()
        WHERE id = %s AND status = 'RECEIVING'
        """,
        (snapshot_id,),
    )


async def finish_snapshot_validation(
    snapshot_id: str,
    *,
    status: str,
    expected_checksum: str,
    actual_checksum: str,
) -> None:
    await get_ops_database().aio_execute_sql(
        """
        UPDATE order_snapshot
        SET status = %s, expected_checksum = %s, actual_checksum = %s, updated_at = NOW()
        WHERE id = %s AND status = 'VERIFYING'
        """,
        (status, expected_checksum, actual_checksum, snapshot_id),
    )


async def activate_ready_order_snapshot(snapshot_id: str) -> None:
    """Point the scope at a ready snapshot and enqueue its trigger exactly once."""
    await get_ops_database().aio_execute_sql(
        """
        WITH ready_snapshot AS MATERIALIZED (
            SELECT id, platform, shop_id, batch_id
            FROM order_snapshot
            WHERE id = %s AND status = 'READY'
        ), activated AS (
            INSERT INTO active_order_snapshot (
                platform, shop_id, snapshot_id, created_at, updated_at
            )
            SELECT platform, shop_id, id, NOW(), NOW()
            FROM ready_snapshot
            ON CONFLICT (platform, shop_id) DO UPDATE
            SET snapshot_id = EXCLUDED.snapshot_id, updated_at = NOW()
            RETURNING snapshot_id
        )
        INSERT INTO outbox_event (
            aggregate_type, aggregate_id, event_type, payload, status,
            created_at, updated_at
        )
        SELECT
            'ORDER_SNAPSHOT', ready.id, 'SNAPSHOT_READY',
            jsonb_build_object(
                'snapshot_id', ready.id,
                'platform', ready.platform,
                'shop_id', ready.shop_id,
                'batch_id', ready.batch_id
            ),
            'PENDING', NOW(), NOW()
        FROM ready_snapshot AS ready
        JOIN activated AS active ON active.snapshot_id = ready.id
        ON CONFLICT (aggregate_type, aggregate_id, event_type) DO NOTHING
        """,
        (snapshot_id,),
    )


async def get_active_order_snapshot(
    platform: str,
    shop_id: str,
) -> Optional[OrderSnapshot]:
    """Return the active snapshot only while it is ready for downstream work."""

    async def fetch_snapshot(database, cursor):  # noqa: ARG001
        row = await cursor.fetchone()
        if row is None:
            return None
        columns = [column.name for column in cursor.description]
        return OrderSnapshot(**dict(zip(columns, row)))

    return await get_ops_database().aio_execute_sql(
        """
        SELECT snapshot.*
        FROM active_order_snapshot AS active
        JOIN order_snapshot AS snapshot ON snapshot.id = active.snapshot_id
        WHERE active.platform = %s AND active.shop_id = %s
          AND snapshot.status IN ('READY', 'TRIGGERED')
        """,
        (platform, shop_id),
        fetch_results=fetch_snapshot,
    )


async def expire_receiving_order_snapshots(now: datetime) -> int:
    """Expire only incomplete manifests whose deadline has passed."""
    return await (
        OrderSnapshot.update(status="EXPIRED", updated_at=now)
        .where(OrderSnapshot.status == "RECEIVING", OrderSnapshot.deadline_at < now)
        .aio_execute()
    )


__all__ = [
    "RecoveryResult", "FencedNodeCompletion", "RuntimePreparation", "owned_job_transaction", "owned_runtime_preparation", "claim_queued_jobs", "renew_job_lease", "recover_expired_jobs", "create_job_with_input", "fetch_queued_jobs", "claim_job", "finish_job", "finish_owned_job", "get_job", "get_job_by_run",
    "find_job_by_idempotency_key", "get_active_template", "get_template_by_version",
    "create_node_instance", "fetch_runnable_nodes", "claim_node_instance", "claim_owned_node",
    "finish_node_instance", "complete_owned_node", "get_node_instance", "get_nodes_for_job",
    "reset_running_nodes", "update_job_checkpoint", "set_job_blocked",
    "put_artefact", "get_artefact", "resolve_artefacts",
    "write_span", "insert_ingestion_event", "insert_ingestion_events", "insert_order_snapshot",
    "lock_order_snapshot", "insert_order_snapshot_line", "insert_order_snapshot_lines",
    "increment_snapshot_received_count", "increment_snapshot_received_count_by",
    "read_order_snapshot_lines",
    "set_snapshot_verifying", "finish_snapshot_validation",
    "activate_ready_order_snapshot", "get_active_order_snapshot",
    "expire_receiving_order_snapshots",
]
