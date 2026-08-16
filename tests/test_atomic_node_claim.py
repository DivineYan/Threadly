import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Job, NodeInstance
from src.engine import dao


@pytest.mark.parametrize(
    ("worker_id", "lease_delta", "expected"),
    [
        ("worker-current", timedelta(minutes=1), True),
        ("worker-wrong", timedelta(minutes=1), False),
        ("worker-current", timedelta(minutes=-1), False),
    ],
)
def test_claim_owned_node_updates_node_and_checkpoint_only_for_current_lease(
    worker_id, lease_delta, expected
):
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        token = uuid4().hex
        job_id = f"atomic_claim_job_{token}"
        node_id = f"atomic_claim_node_{token}"
        try:
            await Job.aio_create(
                id=job_id,
                run_id=f"run_{job_id}",
                business="test",
                template_code="test",
                template_version=1,
                status="running",
                priority=10,
                trigger_source="manual",
                worker_id="worker-current",
                lease_until=datetime.now(timezone.utc).replace(tzinfo=None) + lease_delta,
            )
            await NodeInstance.aio_create(
                id=node_id,
                job_id=job_id,
                node_id="step",
                kind="test",
                status="pending",
            )

            assert await dao.claim_owned_node(job_id, worker_id, node_id) is expected

            job = await Job.aio_get_or_none(Job.id == job_id)
            node = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            if expected:
                assert job.current_node_instance_id == node_id
                assert node.status == "running"
            else:
                assert job.current_node_instance_id is None
                assert node.status == "pending"
        finally:
            await NodeInstance.delete().where(NodeInstance.id == node_id).aio_execute()
            await Job.delete().where(Job.id == job_id).aio_execute()
            await close_database()

    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()
