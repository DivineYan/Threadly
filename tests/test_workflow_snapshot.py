import asyncio
from types import SimpleNamespace

from src.config import EngineSettings
from src.engine import pipeline as pipeline_module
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
