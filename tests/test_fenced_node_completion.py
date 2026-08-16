import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Artefact, Job, NodeInstance
from src.engine import dao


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
            left, right = await asyncio.gather(
                dao.complete_owned_node(
                    job_id, "worker-current", left_id, status="succeeded",
                    out_artefact_kind="result", out_artefact_payload={"parent": "left"},
                    downstream=downstream,
                ),
                dao.complete_owned_node(
                    job_id, "worker-current", right_id, status="succeeded",
                    out_artefact_kind="result", out_artefact_payload={"parent": "right"},
                    downstream=downstream,
                ),
            )
            assert left is not None and right is not None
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
