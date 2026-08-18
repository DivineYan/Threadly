import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from src.config import KafkaSettings
from src.ingestion import consumer as consumer_module


def _event(event_id: str) -> dict:
    return {
        "event_id": event_id,
        "event_type": "BATCH_STARTED",
        "platform": "shopify",
        "shop_id": "shop-1",
        "batch_id": "batch-1",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "expected_count": 1,
    }


class _FakeConsumer:
    instances = []
    records = []
    partition = consumer_module.TopicPartition("order.snapshot.v1", 0)

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.listener = None
        self.commits = []
        self.actions = []
        self._delivered = False
        self._stopped = False
        self.instances.append(self)

    def subscribe(self, *, topics, listener):
        self.topics = topics
        self.listener = listener

    async def start(self):
        return None

    async def stop(self):
        self._stopped = True

    def assignment(self):
        return {self.partition}

    async def getmany(self, **kwargs):
        if not self._delivered:
            self._delivered = True
            records = list(type(self).records)
            return {self.partition: records} if records else {}
        await asyncio.sleep(0.001)
        return {}

    async def commit(self, offsets):
        self.commits.append(offsets)

    def pause(self, *partitions):
        self.actions.append(("pause", set(partitions)))

    def resume(self, *partitions):
        self.actions.append(("resume", set(partitions)))


def _record(offset: int):
    return SimpleNamespace(
        topic="order.snapshot.v1",
        partition=0,
        offset=offset,
        value=_event(f"event-{offset}"),
    )


def _settings(**changes) -> KafkaSettings:
    defaults = {
        "queue_capacity": 4,
        "processor_concurrency": 2,
        "pause_high_watermark": 3,
        "resume_low_watermark": 1,
    }
    defaults.update(changes)
    return KafkaSettings(**defaults)


async def _wait_until(predicate) -> None:
    for _ in range(1000):
        if predicate():
            return
        await asyncio.sleep(0.001)
    raise AssertionError("condition was not reached")


@pytest.fixture(autouse=True)
def fake_consumer(monkeypatch):
    _FakeConsumer.instances = []
    _FakeConsumer.records = []
    monkeypatch.setattr(consumer_module, "AIOKafkaConsumer", _FakeConsumer)


def test_commit_happens_only_after_processor_success():
    async def scenario():
        _FakeConsumer.records = [_record(5)]
        entered = asyncio.Event()
        release = asyncio.Event()

        async def process(event, metadata):
            entered.set()
            await release.wait()

        consumer = consumer_module.KafkaOrderConsumer(_settings(), process)
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        assert fake.kwargs["enable_auto_commit"] is False
        await entered.wait()
        assert fake.commits == []

        release.set()
        await _wait_until(lambda: len(fake.commits) == 1)
        committed = fake.commits[0][_FakeConsumer.partition]
        assert committed == 6
        await consumer.stop()

    asyncio.run(scenario())


def test_full_queue_pauses_assignment_and_drain_resumes_it():
    async def scenario():
        _FakeConsumer.records = [_record(1)]
        release = asyncio.Event()
        completed = asyncio.Event()

        async def process(event, metadata):
            await release.wait()
            completed.set()

        settings = _settings(
            queue_capacity=1,
            processor_concurrency=1,
            pause_high_watermark=1,
            resume_low_watermark=0,
        )
        consumer = consumer_module.KafkaOrderConsumer(settings, process)
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await _wait_until(lambda: any(action == "pause" for action, _ in fake.actions))
        release.set()
        await completed.wait()
        await _wait_until(lambda: any(action == "resume" for action, _ in fake.actions))

        actions = [action for action, _ in fake.actions]
        assert "pause" in actions
        assert actions.index("pause") < actions.index("resume")
        await consumer.stop()

    asyncio.run(scenario())


def test_failed_record_blocks_later_partition_offset_commit():
    async def scenario():
        _FakeConsumer.records = [_record(10), _record(11)]
        processed = set()

        async def process(event, metadata):
            processed.add(metadata["offset"])
            if metadata["offset"] == 10:
                raise RuntimeError("bad record")

        consumer = consumer_module.KafkaOrderConsumer(_settings(), process)
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await _wait_until(lambda: processed == {10, 11})
        await _wait_until(lambda: consumer._queue.empty())

        assert fake.commits == []
        await consumer.stop()

    asyncio.run(scenario())


def test_stop_drains_records_already_accepted():
    async def scenario():
        _FakeConsumer.records = [_record(20)]
        entered = asyncio.Event()
        release = asyncio.Event()
        completed = asyncio.Event()

        async def process(event, metadata):
            entered.set()
            await release.wait()
            completed.set()

        consumer = consumer_module.KafkaOrderConsumer(_settings(), process)
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await entered.wait()

        stopping = asyncio.create_task(consumer.stop())
        await asyncio.sleep(0)
        assert not stopping.done()
        assert not fake._stopped

        release.set()
        await stopping
        assert completed.is_set()
        assert fake._stopped

    asyncio.run(scenario())
