import asyncio
from types import SimpleNamespace

from src.config import EngineSettings
from src.engine import job_manager as job_manager_module
from src.engine.job_manager import JobManager


def test_job_manager_claims_only_available_capacity_and_retains_tasks(monkeypatch):
    async def scenario():
        release_runner = asyncio.Event()
        claim_limits = []
        jobs = [
            SimpleNamespace(id="job-1", template_code="flow"),
            SimpleNamespace(id="job-2", template_code="flow"),
        ]

        async def claim(worker_id, limit, lease_seconds):
            claim_limits.append(limit)
            return jobs if len(claim_limits) == 1 else []

        async def get_template(template_code):
            return SimpleNamespace(code=template_code)

        class BlockingRunner:
            def __init__(self, job, template, **kwargs):
                self.job = job

            async def run(self):
                await release_runner.wait()

        monkeypatch.setattr(job_manager_module.dao, "claim_queued_jobs", claim)
        monkeypatch.setattr(job_manager_module.dao, "get_active_template", get_template)
        monkeypatch.setattr(job_manager_module, "WorkflowRunner", BlockingRunner)

        manager = JobManager(EngineSettings(slot_pool_size=2, claim_batch_size=10))
        poll_once = getattr(manager, "_poll_once", None)
        assert callable(poll_once), "JobManager must expose one bounded poll iteration"

        await poll_once()
        await asyncio.sleep(0)
        assert claim_limits == [2]
        assert len(manager._running_tasks) == 2

        await poll_once()
        assert claim_limits == [2]

        release_runner.set()
        await asyncio.gather(*manager._running_tasks)
        await asyncio.sleep(0)
        assert manager._running_tasks == set()

    asyncio.run(scenario())


def test_job_manager_refills_slot_immediately_after_task_finishes(monkeypatch):
    async def scenario():
        release_first = asyncio.Event()
        first_started = asyncio.Event()
        second_started = asyncio.Event()
        jobs = [
            SimpleNamespace(id="job-1", template_code="flow"),
            SimpleNamespace(id="job-2", template_code="flow"),
        ]

        async def claim(worker_id, limit, lease_seconds):
            return [jobs.pop(0)] if jobs else []

        async def get_template(template_code):
            return SimpleNamespace(code=template_code)

        class Runner:
            def __init__(self, job, template, **kwargs):
                self.job = job

            async def run(self):
                if self.job.id == "job-1":
                    first_started.set()
                    await release_first.wait()
                else:
                    second_started.set()

        monkeypatch.setattr(job_manager_module.dao, "claim_queued_jobs", claim)
        monkeypatch.setattr(job_manager_module.dao, "get_active_template", get_template)
        monkeypatch.setattr(job_manager_module, "WorkflowRunner", Runner)

        manager = JobManager(
            EngineSettings(
                slot_pool_size=1,
                claim_batch_size=1,
                queue_poll_interval_seconds=60,
            )
        )
        await manager.start()
        try:
            await asyncio.wait_for(first_started.wait(), timeout=0.2)
            release_first.set()
            await asyncio.wait_for(second_started.wait(), timeout=0.2)
        finally:
            await manager.stop()

    asyncio.run(scenario())
