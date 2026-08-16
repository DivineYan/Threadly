import asyncio
import os
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Artefact, Job
from src.engine import dao


@pytest.mark.parametrize("input_payload", [{"value": 1}, {}], ids=["populated", "empty"])
def test_concurrent_idempotent_creates_return_one_job_and_one_input_artefact(input_payload):
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")
    create = getattr(dao, "create_job_with_input", None)
    assert callable(create), "DAO must create Job and input artefact transactionally"

    async def scenario():
        init_database(get_settings())
        token = uuid4().hex
        key = f"idem-{token}"

        def fields(suffix):
            return {
                "id": f"job-{token}-{suffix}",
                "run_id": f"run-{token}-{suffix}",
                "business": "test",
                "template_code": "test",
                "template_version": 1,
                "status": "queued",
                "priority": 10,
                "trigger_source": "webhook",
                "idempotency_key": key,
            }

        try:
            first, second = await asyncio.gather(
                create(job_fields=fields("a"), input_payload=input_payload),
                create(job_fields=fields("b"), input_payload=input_payload),
            )
            jobs = await Job.select().where(Job.idempotency_key == key).aio_execute()
            artefacts = await Artefact.select().where(
                Artefact.job_id.in_([f"job-{token}-a", f"job-{token}-b"])
            ).aio_execute()
            assert first[0].id == second[0].id == jobs[0].id
            assert sorted([first[1], second[1]]) == [False, True]
            assert len(jobs) == 1
            assert len(artefacts) == 1
            assert jobs[0].input_artefact_ref == artefacts[0].ref
        finally:
            job_ids = [row.id for row in await Job.select().where(Job.idempotency_key == key).aio_execute()]
            if job_ids:
                await Artefact.delete().where(Artefact.job_id.in_(job_ids)).aio_execute()
                await Job.delete().where(Job.id.in_(job_ids)).aio_execute()
            await close_database()

    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()
