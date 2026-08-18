import asyncio
from types import SimpleNamespace

import pytest

from src.ingestion.outbox_dispatcher import OutboxDispatcher, _ClaimedEvent


def _event() -> _ClaimedEvent:
    return _ClaimedEvent(
        id=17,
        snapshot_id="snapshot-1",
        payload={"source": "outbox"},
        platform="shopify",
        shop_id="shop-1",
        batch_id="batch-1",
        received_count=2,
        actual_checksum="abc123",
        snapshot_status="READY",
    )


class _IdempotentPipeline:
    def __init__(self) -> None:
        self.jobs = {}
        self.contexts = []

    async def run(self, context) -> None:
        self.contexts.append(context)
        job = self.jobs.setdefault(
            context.idempotency_key,
            SimpleNamespace(id=f"job-{len(self.jobs) + 1}"),
        )
        context.resolved_job = job


class _MemoryDispatcher(OutboxDispatcher):
    def __init__(self, pipeline, *, fail_completion_once: bool = False) -> None:
        super().__init__(pipeline=pipeline)
        self.event = _event()
        self.status = "PENDING"
        self.job_id = None
        self.fail_completion_once = fail_completion_once

    async def _claim_one(self):
        if self.status == "PUBLISHED":
            return None
        self.status = "PROCESSING"
        return self.event

    async def _complete(self, event_id, snapshot_id, job_id):
        if self.fail_completion_once:
            self.fail_completion_once = False
            raise RuntimeError("simulated crash before Outbox completion")
        assert event_id == self.event.id
        assert snapshot_id == self.event.snapshot_id
        self.status = "PUBLISHED"
        self.job_id = job_id
        return True


def test_ready_outbox_creates_one_job_with_snapshot_payload():
    async def scenario():
        pipeline = _IdempotentPipeline()
        dispatcher = _MemoryDispatcher(pipeline)

        assert await dispatcher.dispatch_once() is True
        assert dispatcher.status == "PUBLISHED"
        assert len(pipeline.jobs) == 1
        context = pipeline.contexts[0]
        assert context.idempotency_key == "order-snapshot:snapshot-1"
        assert context.template_code == "order_ingestion_v1"
        assert context.input_payload == {
            "source": "outbox",
            "snapshot_id": "snapshot-1",
            "platform": "shopify",
            "shop_id": "shop-1",
            "batch_id": "batch-1",
            "row_count": 2,
            "checksum": "abc123",
        }

    asyncio.run(scenario())


def test_dispatcher_rerun_keeps_one_job():
    async def scenario():
        pipeline = _IdempotentPipeline()
        dispatcher = _MemoryDispatcher(pipeline)

        assert await dispatcher.dispatch_once() is True
        assert await dispatcher.dispatch_once() is False
        assert len(pipeline.jobs) == 1

    asyncio.run(scenario())


def test_process_exit_after_job_creation_converges_to_one_job_and_published_outbox():
    async def scenario():
        pipeline = _IdempotentPipeline()
        dispatcher = _MemoryDispatcher(pipeline, fail_completion_once=True)

        with pytest.raises(RuntimeError, match="simulated crash"):
            await dispatcher.dispatch_once()
        assert dispatcher.status == "PROCESSING"
        assert len(pipeline.jobs) == 1

        assert await dispatcher.dispatch_once() is True
        assert dispatcher.status == "PUBLISHED"
        assert dispatcher.job_id == "job-1"
        assert len(pipeline.jobs) == 1
        assert len(pipeline.contexts) == 2
        assert {
            context.idempotency_key for context in pipeline.contexts
        } == {"order-snapshot:snapshot-1"}

    asyncio.run(scenario())
