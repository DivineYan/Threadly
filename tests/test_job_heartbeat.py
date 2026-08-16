import asyncio
import importlib
import importlib.util

import pytest
from types import SimpleNamespace

from src.engine import workflow_runner as runner_module


def load_lease_module():
    spec = importlib.util.find_spec("src.engine.job_lease")
    assert spec is not None, "job lease ownership guard must exist"
    return importlib.import_module("src.engine.job_lease")


def test_lease_guard_marks_ownership_lost_after_rejected_renewal(monkeypatch):
    lease_module = load_lease_module()
    async def scenario():
        renewals = 0

        async def reject_renewal(job_id, worker_id, lease_seconds):
            nonlocal renewals
            renewals += 1
            return False

        monkeypatch.setattr(lease_module.dao, "renew_job_lease", reject_renewal)
        guard = lease_module.JobLeaseGuard(
            job_id="job-1",
            worker_id="worker-old",
            lease_seconds=1,
            heartbeat_interval_seconds=0.01,
        )

        guard.start()
        await asyncio.wait_for(guard.ownership_lost.wait(), timeout=0.2)

        assert renewals == 1
        with pytest.raises(lease_module.JobLeaseLost):
            guard.assert_owned()
        await guard.stop()

    asyncio.run(scenario())


def test_lease_guard_remains_owned_after_successful_renewal(monkeypatch):
    lease_module = load_lease_module()
    async def scenario():
        renewed = asyncio.Event()

        async def accept_renewal(job_id, worker_id, lease_seconds):
            renewed.set()
            return True

        monkeypatch.setattr(lease_module.dao, "renew_job_lease", accept_renewal)
        guard = lease_module.JobLeaseGuard(
            job_id="job-1",
            worker_id="worker-current",
            lease_seconds=1,
            heartbeat_interval_seconds=0.01,
        )

        guard.start()
        await asyncio.wait_for(renewed.wait(), timeout=0.2)
        guard.assert_owned()
        assert not guard.ownership_lost.is_set()
        await guard.stop()

    asyncio.run(scenario())


def test_workflow_runner_does_not_write_terminal_state_after_ownership_loss(monkeypatch):
    lease_module = load_lease_module()

    async def scenario():
        terminal_writes = []

        async def reset_running_nodes(job_id):
            return 0

        async def finish_owned_job(job_id, worker_id, status, error=None):
            terminal_writes.append((job_id, worker_id, status))
            return True

        monkeypatch.setattr(runner_module.dao, "reset_running_nodes", reset_running_nodes)
        monkeypatch.setattr(runner_module.dao, "finish_owned_job", finish_owned_job)

        def ownership_check():
            raise lease_module.JobLeaseLost("stale owner")

        job = SimpleNamespace(id="job-1", run_id="run-1", extra=None)
        template = SimpleNamespace(nodes=[], edges=[])
        runner = runner_module.WorkflowRunner(
            job,
            template,
            worker_id="worker-old",
            ownership_check=ownership_check,
        )
        await runner.run()

        assert terminal_writes == []

    asyncio.run(scenario())


def test_worker_runner_stops_before_node_execution_when_atomic_claim_loses_lease(monkeypatch):
    lease_module = load_lease_module()

    async def scenario():
        async def reject_claim(job_id, worker_id, node_instance_id):
            assert (job_id, worker_id, node_instance_id) == ("job-1", "worker-old", "node-1")
            return False

        def fail_legacy_claim(node_instance_id):
            raise AssertionError("worker runner must use the fenced atomic claim")

        monkeypatch.setattr(runner_module.dao, "claim_owned_node", reject_claim)
        monkeypatch.setattr(runner_module.dao, "claim_node_instance", fail_legacy_claim)
        job = SimpleNamespace(id="job-1", run_id="run-1", extra=None)
        template = SimpleNamespace(nodes=[], edges=[])
        node = SimpleNamespace(id="node-1")
        runner = runner_module.WorkflowRunner(job, template, worker_id="worker-old")

        with pytest.raises(lease_module.JobLeaseLost):
            await runner._run_one(node)

    asyncio.run(scenario())
