import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from src.engine import workflow_runner as runner_module
from src.engine import dao
from src.engine.node_handler import NodeResult


def _node(node_id, *, status="pending", attempt=0, out_artefact_ref=None):
    return SimpleNamespace(
        id=f"ni-{node_id}-{attempt}",
        job_id="job-1",
        node_id=node_id,
        kind="sync",
        status=status,
        attempt=attempt,
        iteration=attempt,
        created_at=datetime.now(timezone.utc),
        in_artefact_refs=[],
        out_artefact_ref=out_artefact_ref,
        checkpoint_data=None,
        leaf_ref=None,
        leaf_action=None,
    )


def test_runner_advances_a_six_node_workflow_from_committed_memory_state(monkeypatch):
    async def scenario():
        calls = {"get_nodes_for_job": 0, "fetch_runnable_nodes": 0, "get_job": 0}
        nodes = []
        finished_node_ids = []
        terminal_status = None

        async def reset_running_nodes(job_id):
            return 0

        async def get_nodes_for_job(job_id):
            calls["get_nodes_for_job"] += 1
            return list(nodes)

        async def fetch_runnable_nodes(job_id):
            calls["fetch_runnable_nodes"] += 1
            return [node for node in nodes if node.status == "pending"]

        async def get_job(job_id):
            calls["get_job"] += 1
            return SimpleNamespace(status="running")

        async def create_node_instance(**kwargs):
            node = _node(
                kwargs["node_id"],
                status=kwargs.get("status", "pending"),
                attempt=kwargs.get("attempt", 0),
            )
            nodes.append(node)
            return node

        async def claim_node_instance(node_id):
            return 1

        async def update_job_checkpoint(job_id, node_id):
            return None

        async def resolve_artefacts(refs):
            return []

        async def finish_node_instance(node_id, status, **kwargs):
            node = next(node for node in nodes if node.id == node_id)
            node.status = status
            node.out_artefact_ref = kwargs.get("out_artefact_ref")
            finished_node_ids.append(node.node_id)

        async def finish_job(job_id, status, error=None):
            nonlocal terminal_status
            terminal_status = status

        monkeypatch.setattr(runner_module.dao, "reset_running_nodes", reset_running_nodes)
        monkeypatch.setattr(runner_module.dao, "get_nodes_for_job", get_nodes_for_job)
        monkeypatch.setattr(runner_module.dao, "fetch_runnable_nodes", fetch_runnable_nodes)
        monkeypatch.setattr(runner_module.dao, "get_job", get_job)
        monkeypatch.setattr(runner_module.dao, "create_node_instance", create_node_instance)
        monkeypatch.setattr(runner_module.dao, "claim_node_instance", claim_node_instance)
        monkeypatch.setattr(runner_module.dao, "update_job_checkpoint", update_job_checkpoint)
        monkeypatch.setattr(runner_module.dao, "resolve_artefacts", resolve_artefacts)
        monkeypatch.setattr(runner_module.dao, "finish_node_instance", finish_node_instance)
        monkeypatch.setattr(runner_module.dao, "finish_job", finish_job)

        class SuccessfulHandler:
            async def run(self, ctx):
                return NodeResult(status="succeeded")

        class FakeSpans:
            def __init__(self, run_id):
                pass

            async def open(self, **kwargs):
                return "span"

            async def close(self, *args, **kwargs):
                return None

        monkeypatch.setattr(runner_module, "get_handler", lambda kind: SuccessfulHandler())
        monkeypatch.setattr(runner_module, "SpanRecorder", FakeSpans)

        node_ids = ["sync", "compliance", "split", "logistics", "echoback", "reconcile"]
        template = SimpleNamespace(
            nodes=[{"node_id": node_id, "kind": "sync"} for node_id in node_ids],
            edges=[{"from": left, "to": right, "type": "seq"} for left, right in zip(node_ids, node_ids[1:])],
        )
        job = SimpleNamespace(id="job-1", run_id="run-1", input_artefact_ref=None, extra=None)

        await runner_module.WorkflowRunner(job, template).run()

        assert calls["get_nodes_for_job"] <= 2
        assert calls["fetch_runnable_nodes"] == 0
        assert calls["get_job"] == 0
        assert terminal_status == "succeeded"
        assert finished_node_ids == node_ids

    asyncio.run(scenario())


def test_failed_node_write_keeps_running_state_and_does_not_schedule_child(monkeypatch):
    async def scenario():
        node = _node("sync", status="running")
        created_children = []

        async def reject_finish(*args, **kwargs):
            raise RuntimeError("database unavailable")

        async def create_node_instance(**kwargs):
            created_children.append(kwargs)
            return _node(kwargs["node_id"])

        monkeypatch.setattr(runner_module.dao, "finish_node_instance", reject_finish)
        monkeypatch.setattr(runner_module.dao, "create_node_instance", create_node_instance)
        job = SimpleNamespace(id="job-1", run_id="run-1", input_artefact_ref=None, extra=None)
        template = SimpleNamespace(
            nodes=[
                {"node_id": "sync", "kind": "sync"},
                {"node_id": "next", "kind": "sync"},
            ],
            edges=[{"from": "sync", "to": "next", "type": "seq"}],
        )
        runner = runner_module.WorkflowRunner(job, template)
        runner._record_created_node(node)

        with pytest.raises(RuntimeError, match="database unavailable"):
            await runner._apply_result(node, template.nodes[0], NodeResult(status="succeeded"))

        assert node.status == "running"
        assert created_children == []
        assert runner._latest_node("next") is None

    asyncio.run(scenario())


def test_retry_success_overrides_an_older_failed_attempt_for_finalization(monkeypatch):
    async def scenario():
        terminal_status = None

        async def finish_job(job_id, status, error=None):
            nonlocal terminal_status
            terminal_status = status

        monkeypatch.setattr(runner_module.dao, "finish_job", finish_job)
        job = SimpleNamespace(id="job-1", run_id="run-1", input_artefact_ref=None, extra=None)
        template = SimpleNamespace(nodes=[{"node_id": "sync", "kind": "sync"}], edges=[])
        runner = runner_module.WorkflowRunner(job, template)
        runner._record_created_node(_node("sync", status="failed", attempt=0))
        runner._record_created_node(_node("sync", status="succeeded", attempt=1))

        await runner._finalize()

        assert terminal_status == "succeeded"

    asyncio.run(scenario())


def test_worker_success_uses_fenced_completion_before_advancing_local_state(monkeypatch):
    """Replacing the atomic completion with separate writes would call the old fence path."""
    async def scenario():
        node = _node("sync", status="pending")
        recorded = []

        async def claim_owned_node(job_id, worker_id, node_id):
            return True

        async def resolve_artefacts(refs):
            return []

        async def complete_owned_node(*args, **kwargs):
            recorded.append((args, kwargs))
            return dao.FencedNodeCompletion("art-sync", ())

        class SuccessfulHandler:
            async def run(self, ctx):
                return NodeResult(
                    status="succeeded", out_artefact_kind="result", out_artefact_payload={"ok": True}
                )

        class FakeSpans:
            def __init__(self, run_id):
                pass

            async def open(self, **kwargs):
                return "span"

            async def close(self, *args, **kwargs):
                return None

        monkeypatch.setattr(runner_module.dao, "claim_owned_node", claim_owned_node)
        monkeypatch.setattr(runner_module.dao, "resolve_artefacts", resolve_artefacts)
        monkeypatch.setattr(runner_module.dao, "complete_owned_node", complete_owned_node)
        monkeypatch.setattr(runner_module, "get_handler", lambda kind: SuccessfulHandler())
        monkeypatch.setattr(runner_module, "SpanRecorder", FakeSpans)
        job = SimpleNamespace(id="job-1", run_id="run-1", input_artefact_ref=None, extra=None)
        template = SimpleNamespace(nodes=[{"node_id": "sync", "kind": "sync"}], edges=[])
        runner = runner_module.WorkflowRunner(job, template, worker_id="worker-current")
        runner.root_span_id = "root"
        runner._record_created_node(node)

        await runner._run_one(node)

        assert node.status == "succeeded"
        assert node.out_artefact_ref == "art-sync"
        assert len(recorded) == 1
        assert recorded[0][1]["downstream"] == []

    asyncio.run(scenario())
