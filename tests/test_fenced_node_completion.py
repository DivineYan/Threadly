import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from peewee_async.connection import connection_context

from src.config import get_settings
from src.database import close_database, get_ops_database, init_database
from src.database.models import Artefact, Job, NodeInstance
from src.engine import dao
from src.engine.workflow_runner import WorkflowRunner


def _run(scenario):
    loop = asyncio.SelectorEventLoop()
    try:
        return loop.run_until_complete(scenario())
    finally:
        loop.close()


async def _create_job(token: str, *, worker_id: str = "worker-current") -> str:
    job_id = f"fenced-completion-job-{token}"
    await Job.aio_create(
        id=job_id,
        run_id=f"run-{job_id}",
        business="test",
        template_code="test",
        template_version=1,
        status="running",
        priority=10,
        trigger_source="manual",
        worker_id=worker_id,
        lease_until=datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=1),
    )
    return job_id


async def _create_node(job_id: str, node_id: str, *, attempt: int = 0, status: str = "running") -> str:
    instance_id = f"fenced-completion-node-{node_id}-{uuid4().hex}"
    await NodeInstance.aio_create(
        id=instance_id,
        job_id=job_id,
        node_id=node_id,
        kind="test",
        status=status,
        attempt=attempt,
    )
    return instance_id


async def _cleanup(job_id: str) -> None:
    await Artefact.delete().where(Artefact.job_id == job_id).aio_execute()
    await NodeInstance.delete().where(NodeInstance.job_id == job_id).aio_execute()
    await Job.delete().where(Job.id == job_id).aio_execute()


async def _wait_for_fenced_completion_waiters(expected: int) -> None:
    """Make the concurrent-join race deterministic before releasing the Job lock."""
    async def fetch_count(database, cursor):  # noqa: ARG001
        return (await cursor.fetchone())[0]

    token = connection_context.set(None)
    try:
        database = get_ops_database()
        deadline = asyncio.get_running_loop().time() + 2
        while True:
            waiting = await database.aio_execute_sql(
                """
                SELECT COUNT(*)
                FROM pg_stat_activity
                WHERE pid <> pg_backend_pid()
                  AND wait_event_type = 'Lock'
                  AND query LIKE '%%WITH locked AS MATERIALIZED%%'
                """,
                fetch_results=fetch_count,
            )
            if waiting >= expected:
                return
            if asyncio.get_running_loop().time() >= deadline:
                raise AssertionError(f"expected {expected} fenced completion waiters, got {waiting}")
            await asyncio.sleep(0.01)
    finally:
        connection_context.reset(token)


async def _complete_on_separate_connection(*args, **kwargs):
    """Tasks inherit contextvars, so detach the test completion from the lock holder."""
    token = connection_context.set(None)
    try:
        return await dao.complete_owned_node(*args, **kwargs)
    finally:
        connection_context.reset(token)


def test_owned_completion_commits_output_node_checkpoint_and_child_together():
    """Removing the fenced completion transaction would split these visible effects."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            completion = await dao.complete_owned_node(
                job_id,
                "worker-current",
                node_id,
                status="succeeded",
                out_artefact_kind="result",
                out_artefact_payload={"ok": True},
                downstream=[{
                    "node_id": "child",
                    "kind": "test",
                    "parent_node_ids": ["parent"],
                }],
            )

            assert completion is not None
            assert completion.out_artefact_ref is not None
            job = await Job.aio_get_or_none(Job.id == job_id)
            parent = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            children = await NodeInstance.select().where(
                NodeInstance.job_id == job_id,
                NodeInstance.node_id == "child",
            ).aio_execute()
            artefact = await Artefact.aio_get_or_none(Artefact.ref == completion.out_artefact_ref)
            assert job.current_node_instance_id == node_id
            assert parent.status == "succeeded"
            assert parent.out_artefact_ref == completion.out_artefact_ref
            assert artefact.payload == {"ok": True}
            assert len(children) == 1
            assert children[0].in_artefact_refs == [completion.out_artefact_ref]
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


@pytest.mark.parametrize(
    ("worker_id", "lease_delta"),
    [("worker-wrong", timedelta(minutes=1)), ("worker-current", timedelta(minutes=-1))],
)
def test_stale_owner_completion_persists_nothing(worker_id, lease_delta):
    """Dropping either worker or lease fencing would write a stale handler result."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            await Job.update(
                lease_until=datetime.now(timezone.utc).replace(tzinfo=None) + lease_delta
            ).where(Job.id == job_id).aio_execute()
            assert await dao.complete_owned_node(
                job_id,
                worker_id,
                node_id,
                status="succeeded",
                out_artefact_kind="result",
                out_artefact_payload={"stale": True},
                downstream=[{
                    "node_id": "child",
                    "kind": "test",
                    "parent_node_ids": ["parent"],
                }],
            ) is None
            job = await Job.aio_get_or_none(Job.id == job_id)
            parent = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert job.current_node_instance_id is None
            assert parent.status == "running"
            artefacts = await Artefact.select().where(Artefact.job_id == job_id).aio_execute()
            children = await NodeInstance.select().where(
                NodeInstance.job_id == job_id, NodeInstance.node_id == "child"
            ).aio_execute()
            assert artefacts == []
            assert children == []
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_completion_rolls_back_output_and_node_when_downstream_insert_fails():
    """Removing the single transaction would leave a finished node after child failure."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            with pytest.raises(Exception):
                await dao.complete_owned_node(
                    job_id,
                    "worker-current",
                    node_id,
                    status="succeeded",
                    out_artefact_kind="result",
                    out_artefact_payload={"must": "rollback"},
                    downstream=[{
                        "node_id": "x" * 65,
                        "kind": "test",
                        "parent_node_ids": ["parent"],
                    }],
                )
            parent = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert parent.status == "running"
            assert parent.out_artefact_ref is None
            artefacts = await Artefact.select().where(Artefact.job_id == job_id).aio_execute()
            assert artefacts == []
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_completion_without_output_clears_a_previous_output_reference():
    """Keeping the old ref would change the existing finish-node overwrite behavior."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            old_ref = await dao.put_artefact(
                job_id, node_id, "parent", "result", payload={"old": True}
            )
            await NodeInstance.update(out_artefact_ref=old_ref).where(
                NodeInstance.id == node_id
            ).aio_execute()
            completion = await dao.complete_owned_node(
                job_id, "worker-current", node_id, status="succeeded"
            )
            assert completion is not None
            assert completion.out_artefact_ref is None
            node = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert node.out_artefact_ref is None
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_empty_output_kind_matches_the_existing_no_output_behavior():
    """Treating an empty kind as an Artefact would diverge from the old runner branch."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            completion = await dao.complete_owned_node(
                job_id,
                "worker-current",
                node_id,
                status="succeeded",
                out_artefact_kind="",
                out_artefact_payload={"ignored": True},
            )
            assert completion is not None
            assert completion.out_artefact_ref is None
            artefacts = await Artefact.select().where(Artefact.job_id == job_id).aio_execute()
            assert artefacts == []
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_concurrent_join_completions_create_one_child():
    """Removing job serialization or child existence fencing would create zero or duplicate joins."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        left_id = await _create_node(job_id, "left")
        right_id = await _create_node(job_id, "right")
        downstream = [{
            "node_id": "join",
            "kind": "test",
            "parent_node_ids": ["left", "right"],
        }]
        try:
            database = get_ops_database()
            async with database.aio_atomic():
                await database.aio_execute_sql(
                    "SELECT 1 FROM job WHERE id = %s FOR UPDATE", (job_id,)
                )
                left_task = asyncio.create_task(_complete_on_separate_connection(
                    job_id, "worker-current", left_id, status="succeeded",
                    out_artefact_kind="result", out_artefact_payload={"parent": "left"},
                    downstream=downstream,
                ))
                right_task = asyncio.create_task(_complete_on_separate_connection(
                    job_id, "worker-current", right_id, status="succeeded",
                    out_artefact_kind="result", out_artefact_payload={"parent": "right"},
                    downstream=downstream,
                ))
                await _wait_for_fenced_completion_waiters(2)
            left, right = await asyncio.gather(left_task, right_task)
            assert left is not None and right is not None
            children = await NodeInstance.select().where(
                NodeInstance.job_id == job_id,
                NodeInstance.node_id == "join",
            ).aio_execute()
            assert len(children) == 1
            parents = await NodeInstance.select().where(
                NodeInstance.id.in_([left_id, right_id])
            ).aio_execute()
            assert len(children[0].in_artefact_refs) == 2, (
                children[0].in_artefact_refs,
                [(parent.node_id, parent.status, parent.out_artefact_ref) for parent in parents],
            )
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_completion_rechecks_lease_after_waiting_for_job_lock():
    """Using statement-start NOW() would let a lease expire while the completion waits."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            await Job.update(
                lease_until=datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(milliseconds=800)
            ).where(Job.id == job_id).aio_execute()
            database = get_ops_database()
            async with database.aio_atomic():
                await database.aio_execute_sql(
                    "SELECT 1 FROM job WHERE id = %s FOR UPDATE", (job_id,)
                )
                task = asyncio.create_task(_complete_on_separate_connection(
                    job_id, "worker-current", node_id, status="succeeded",
                    out_artefact_kind="result", out_artefact_payload={"late": True},
                ))
                await _wait_for_fenced_completion_waiters(1)
                await asyncio.sleep(0.9)
            assert await task is None
            node = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert node.status == "running"
            artefacts = await Artefact.select().where(Artefact.job_id == job_id).aio_execute()
            assert artefacts == []
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_older_attempt_completion_cannot_schedule_after_a_newer_attempt_exists():
    """Treating the current node as latest would schedule work from a superseded attempt."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        old_attempt = await _create_node(job_id, "retrying", attempt=0)
        await _create_node(job_id, "retrying", attempt=1, status="pending")
        try:
            result = await dao.complete_owned_node(
                job_id,
                "worker-current",
                old_attempt,
                status="succeeded",
                out_artefact_kind="result",
                out_artefact_payload={"old": True},
                downstream=[{
                    "node_id": "child",
                    "kind": "test",
                    "parent_node_ids": ["retrying"],
                }],
            )
            assert result is not None
            children = await NodeInstance.select().where(
                NodeInstance.job_id == job_id,
                NodeInstance.node_id == "child",
            ).aio_execute()
            assert children == []
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_runtime_preparation_fences_and_returns_reset_nodes_in_one_operation():
    """Splitting the lease fence, reset, and runtime load adds two round trips per Job."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent", status="running")
        try:
            async with dao.owned_runtime_preparation(job_id, "worker-current") as prepared:
                assert prepared is not None
                assert prepared.recovered == 1
                assert [node.id for node in prepared.nodes] == [node_id]
                assert prepared.nodes[0].status == "pending"
            node = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert node.status == "pending"

            await NodeInstance.update(status="running").where(NodeInstance.id == node_id).aio_execute()
            async with dao.owned_runtime_preparation(job_id, "worker-wrong") as rejected:
                assert rejected is None
            node = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert node.status == "running"
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_completion_cache_uses_the_jsonb_normalized_output_value():
    """Caching the handler object would preserve tuples and integer keys unlike a recovery reload."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        node_id = await _create_node(job_id, "parent")
        try:
            completion = await dao.complete_owned_node(
                job_id,
                "worker-current",
                node_id,
                status="succeeded",
                out_artefact_kind="result",
                out_artefact_payload={"tuple": ("left", "right"), 7: "integer-key"},
            )
            assert completion is not None
            assert completion.out_artefact == {
                "ref": completion.out_artefact_ref,
                "kind": "result",
                "payload": {"tuple": ["left", "right"], "7": "integer-key"},
                "url": None,
            }

            runner = WorkflowRunner(
                SimpleNamespace(id=job_id, run_id=f"run-{job_id}", input_artefact_ref=None, extra=None),
                SimpleNamespace(nodes=[], edges=[]),
                worker_id="worker-current",
            )
            runner._cache_committed_output(completion.out_artefact)
            cached = await runner._resolve_input_artefacts([completion.out_artefact_ref])
            reloaded = await dao.resolve_artefacts([completion.out_artefact_ref])
            assert cached == reloaded == [completion.out_artefact]
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)


def test_join_uses_latest_retry_attempt_not_an_older_failed_attempt():
    """Selecting any historical failed parent instead of its latest attempt blocks valid work."""
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = await _create_job(uuid4().hex)
        old_attempt = await _create_node(job_id, "retrying", attempt=0, status="failed")
        retry_attempt = await _create_node(job_id, "retrying", attempt=1)
        stable_parent = await _create_node(job_id, "stable", status="succeeded")
        stable_ref = await dao.put_artefact(
            job_id, stable_parent, "stable", "result", payload={"stable": True}
        )
        await dao.finish_node_instance(stable_parent, "succeeded", out_artefact_ref=stable_ref)
        try:
            result = await dao.complete_owned_node(
                job_id,
                "worker-current",
                retry_attempt,
                status="succeeded",
                out_artefact_kind="result",
                out_artefact_payload={"retry": True},
                downstream=[{
                    "node_id": "join",
                    "kind": "test",
                    "parent_node_ids": ["retrying", "stable"],
                }],
            )
            assert result is not None
            children = await NodeInstance.select().where(
                NodeInstance.job_id == job_id,
                NodeInstance.node_id == "join",
            ).aio_execute()
            assert len(children) == 1
            assert len(children[0].in_artefact_refs) == 2
        finally:
            await _cleanup(job_id)
            await close_database()

    _run(scenario)
