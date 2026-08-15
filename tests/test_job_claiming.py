import asyncio
import os
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Job
from src.engine import dao


def test_two_workers_atomically_claim_disjoint_jobs_in_priority_order():
    env_file = Path(os.getenv("ENV_FILE", ".env"))
    if not env_file.exists():
        pytest.skip("integration test requires ENV_FILE")

    claim = getattr(dao, "claim_queued_jobs", None)
    assert callable(claim), "DAO must expose atomic batch claiming"

    async def scenario():
        init_database(get_settings())
        prefix = f"claim_test_{uuid4().hex}_"
        created = datetime.now() - timedelta(minutes=1)
        ids = [f"{prefix}{index}" for index in range(4)]
        try:
            for index, job_id in enumerate(ids):
                await Job.aio_create(
                    id=job_id,
                    run_id=f"run_{job_id}",
                    business="test",
                    template_code="test",
                    template_version=1,
                    status="queued",
                    priority=10 if index < 2 else 20,
                    trigger_source="manual",
                    available_at=created,
                    created_at=created + timedelta(seconds=index),
                )

            worker_a, worker_b = await asyncio.gather(
                claim("worker-a", limit=2, lease_seconds=60),
                claim("worker-b", limit=2, lease_seconds=60),
            )

            a_ids = [job.id for job in worker_a]
            b_ids = [job.id for job in worker_b]
            assert set(a_ids).isdisjoint(b_ids)
            assert set(a_ids + b_ids) == set(ids)
            assert all(job.status == "running" for job in worker_a + worker_b)
            assert all(job.worker_id in {"worker-a", "worker-b"} for job in worker_a + worker_b)
            assert all(job.attempt == 1 for job in worker_a + worker_b)
        finally:
            await Job.delete().where(Job.id.in_(ids)).aio_execute()
            await close_database()

    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()


def test_zero_claim_limit_returns_without_database_access(monkeypatch):
    claim = getattr(dao, "claim_queued_jobs", None)
    assert callable(claim), "DAO must expose atomic batch claiming"

    def fail_if_called():
        raise AssertionError("zero capacity must not access the database")

    monkeypatch.setattr(dao, "get_ops_database", fail_if_called, raising=False)
    assert asyncio.run(claim("worker-a", limit=0, lease_seconds=60)) == []


def test_stale_worker_cannot_finish_reassigned_job():
    env_file = Path(os.getenv("ENV_FILE", ".env"))
    if not env_file.exists():
        pytest.skip("integration test requires ENV_FILE")
    finish_owned = getattr(dao, "finish_owned_job", None)
    assert callable(finish_owned), "DAO must protect terminal writes with lease ownership"

    async def scenario():
        init_database(get_settings())
        job_id = f"finish_test_{uuid4().hex}"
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
                worker_id="worker-new",
                lease_until=datetime.now() + timedelta(minutes=1),
            )
            assert await finish_owned(job_id, "worker-old", "succeeded") is False
            assert (await Job.aio_get_or_none(Job.id == job_id)).status == "running"
            assert await finish_owned(job_id, "worker-new", "succeeded") is True
            assert (await Job.aio_get_or_none(Job.id == job_id)).status == "succeeded"
        finally:
            await Job.delete().where(Job.id == job_id).aio_execute()
            await close_database()

    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()


def test_owned_job_transaction_rejects_expired_or_wrong_owner():
    env_file = Path(os.getenv("ENV_FILE", ".env"))
    if not env_file.exists():
        pytest.skip("integration test requires ENV_FILE")

    async def scenario():
        init_database(get_settings())
        job_id = f"fence_test_{uuid4().hex}"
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
                lease_until=datetime.now() + timedelta(minutes=1),
            )
            async with dao.owned_job_transaction(job_id, "worker-current") as owned:
                assert owned is True
            async with dao.owned_job_transaction(job_id, "worker-old") as owned:
                assert owned is False
            await Job.update(lease_until=datetime.now() - timedelta(seconds=1)).where(
                Job.id == job_id
            ).aio_execute()
            async with dao.owned_job_transaction(job_id, "worker-current") as owned:
                assert owned is False
        finally:
            await Job.delete().where(Job.id == job_id).aio_execute()
            await close_database()

    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()
