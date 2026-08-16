import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

from src.config import EngineSettings
from src.engine import pipeline as pipeline_module
from src.engine.scheduler import base as scheduler_module
from src.engine.job_manager import JobManager
from src.engine.template_cache import TemplateSnapshot


def test_pipeline_stores_template_snapshot_with_prompt_metadata(monkeypatch):
    async def scenario():
        snapshot = TemplateSnapshot(
            code="fulfillment_v1",
            version=7,
            business="fulfillment",
            nodes=[{"node_id": "sync", "kind": "sync"}],
            edges=[],
        )
        captured = {}

        async def get_active(code):
            assert code == "fulfillment_v1"
            return snapshot

        async def create_job_with_input(*, job_fields, input_payload):
            captured.update(job_fields)
            return SimpleNamespace(id=job_fields["id"]), False

        monkeypatch.setattr(pipeline_module.template_cache, "get_active", get_active)
        monkeypatch.setattr(
            pipeline_module.dao,
            "create_job_with_input",
            create_job_with_input,
        )
        ctx = pipeline_module.PipelineContext(
            trigger_source="webhook",
            template_code="fulfillment_v1",
            prompt_variant={"variant_id": "main"},
            prompt_variant_shadow={"variant_id": "shadow"},
        )

        await pipeline_module.mw_template_resolve(
            ctx,
            lambda: pipeline_module.mw_enqueue_job(ctx, _noop),
        )

        assert captured["extra"]["workflow_snapshot"] == {
            "code": "fulfillment_v1",
            "version": 7,
            "business": "fulfillment",
            "nodes": [{"node_id": "sync", "kind": "sync"}],
            "edges": [],
        }
        assert captured["extra"]["prompt_variant"] == {"variant_id": "main"}
        assert captured["extra"]["prompt_variant_shadow"] == {"variant_id": "shadow"}
        assert captured["template_version"] == 7

    asyncio.run(scenario())


async def _noop():
    return None


def test_cron_job_stores_template_snapshot(monkeypatch):
    async def scenario():
        captured = {}
        template = SimpleNamespace(
            code="analysis_v1",
            version=1,
            business="analysis",
            nodes=[{"node_id": "load", "kind": "query"}],
            edges=[],
        )
        trigger = SimpleNamespace(
            id="trigger-1",
            code="daily-analysis",
            template_code="analysis_v1",
            config={},
        )

        async def get_template(_query):
            return template

        async def create_job(**fields):
            captured.update(fields)

        class Query:
            def where(self, *_args):
                return self

            async def aio_execute(self):
                return 1

        monkeypatch.setattr(
            scheduler_module,
            "WorkflowTemplate",
            SimpleNamespace(code=object(), aio_get_or_none=get_template),
        )
        monkeypatch.setattr(scheduler_module, "Job", SimpleNamespace(aio_create=create_job))
        monkeypatch.setattr(
            scheduler_module,
            "Trigger",
            SimpleNamespace(id=object(), update=lambda **_kwargs: Query()),
        )

        await scheduler_module.DbPollScheduler()._fire(trigger, datetime.now(timezone.utc))
        template.nodes[0]["kind"] = "changed"

        resolved = await JobManager(EngineSettings())._resolve_template(
            SimpleNamespace(
                template_code=captured["template_code"],
                template_version=captured["template_version"],
                extra=captured["extra"],
            )
        )

        assert captured["extra"]["workflow_snapshot"] == {
            "code": "analysis_v1",
            "version": 1,
            "business": "analysis",
            "nodes": [{"node_id": "load", "kind": "query"}],
            "edges": [],
        }
        assert resolved.nodes == [{"node_id": "load", "kind": "query"}]

    asyncio.run(scenario())


def test_job_manager_builds_template_from_job_snapshot(monkeypatch):
    async def fail_legacy(code, version):
        raise AssertionError("snapshot jobs must not query legacy templates")

    manager = JobManager(EngineSettings())
    monkeypatch.setattr(manager.template_cache, "get_legacy", fail_legacy)
    job = SimpleNamespace(
        template_code="fulfillment_v1",
        template_version=1,
        extra={
            "workflow_snapshot": {
                "code": "fulfillment_v1",
                "version": 1,
                "business": "fulfillment",
                "nodes": [{"node_id": "sync", "kind": "sync"}],
                "edges": [],
            }
        },
    )

    template = asyncio.run(manager._resolve_template(job))

    assert template.version == 1
    assert template.nodes == [{"node_id": "sync", "kind": "sync"}]
    template.nodes.append({"node_id": "mutated"})
    assert job.extra["workflow_snapshot"]["nodes"] == [
        {"node_id": "sync", "kind": "sync"}
    ]


def test_legacy_job_rejects_different_bound_version(monkeypatch):
    async def missing_version(code, version):
        assert (code, version) == ("fulfillment_v1", 2)
        return None

    manager = JobManager(EngineSettings())
    monkeypatch.setattr(manager.template_cache, "get_legacy", missing_version)
    job = SimpleNamespace(
        template_code="fulfillment_v1",
        template_version=2,
        extra=None,
    )

    assert asyncio.run(manager._resolve_template(job)) is None
