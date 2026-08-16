import asyncio

from src.engine import pipeline as pipeline_module


def test_idempotency_middleware_defers_to_atomic_create(monkeypatch):
    async def fail_pre_read(key):
        raise AssertionError("first-write path must not pre-read the idempotency key")

    reached = False

    async def next_step():
        nonlocal reached
        reached = True

    monkeypatch.setattr(pipeline_module.dao, "find_job_by_idempotency_key", fail_pre_read)
    ctx = pipeline_module.PipelineContext(
        trigger_source="webhook",
        idempotency_key="shopify:event-1",
        template_code="fulfillment_v1",
    )

    asyncio.run(pipeline_module.mw_idempotency(ctx, next_step))

    assert reached is True
    assert ctx.existing_job_id is None
