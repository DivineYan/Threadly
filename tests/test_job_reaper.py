import asyncio
import os
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Job, NodeInstance
from src.engine import dao


def test_expired_jobs_are_requeued_or_failed_by_attempt_limit():
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")
    recover = getattr(dao, "recover_expired_jobs", None)
    assert callable(recover), "DAO must recover expired leases"

    async def scenario():
        init_database(get_settings())
        prefix = f"reaper_test_{uuid4().hex}_"
        requeue_id, fail_id, healthy_id, blocked_id = [
            f"{prefix}{name}" for name in ("requeue", "fail", "healthy", "blocked")
        ]
        node_id = f"ni_{prefix}"
        expired = datetime.now() - timedelta(minutes=1)
        future = datetime.now() + timedelta(minutes=1)
        try:
            for job_id, attempt, lease_until in (
                (requeue_id, 2, expired),
                (fail_id, 3, expired),
                (healthy_id, 2, future),
            ):
                await Job.aio_create(
                    id=job_id,
                    run_id=f"run_{job_id}",
                    business="test",
                    template_code="test",
                    template_version=1,
                    status="running",
                    priority=10,
                    trigger_source="manual",
                    worker_id="dead-worker",
                    lease_until=lease_until,
                    attempt=attempt,
                )
            await Job.aio_create(
                id=blocked_id,
                run_id=f"run_{blocked_id}",
                business="test",
                template_code="test",
                template_version=1,
                status="blocked",
                priority=10,
                trigger_source="manual",
                attempt=2,
            )
            await NodeInstance.aio_create(
                id=node_id,
                job_id=requeue_id,
                node_id="step",
                kind="test",
                status="running",
            )

            result = await recover(max_attempts=3, limit=100)

            requeued = await Job.aio_get_or_none(Job.id == requeue_id)
            failed = await Job.aio_get_or_none(Job.id == fail_id)
            healthy = await Job.aio_get_or_none(Job.id == healthy_id)
            blocked = await Job.aio_get_or_none(Job.id == blocked_id)
            node = await NodeInstance.aio_get_or_none(NodeInstance.id == node_id)
            assert result.requeued == 1
            assert result.failed == 1
            assert requeued.status == "queued" and requeued.worker_id is None
            assert failed.status == "failed" and failed.worker_id is None
            assert healthy.status == "running"
            assert blocked.status == "blocked"
            assert node.status == "pending"
        finally:
            await NodeInstance.delete().where(NodeInstance.id == node_id).aio_execute()
            await Job.delete().where(
                Job.id.in_([requeue_id, fail_id, healthy_id, blocked_id])
            ).aio_execute()
            await close_database()

    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()
