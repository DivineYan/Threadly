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


def _line_event(offset: int, *, batch_id: str = "batch-1") -> dict:
    return {
        "event_id": f"line-{offset}",
        "event_type": "ORDER_LINE",
        "platform": "shopify",
        "shop_id": "shop-1",
        "batch_id": batch_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "line_no": offset,
        "order_id": f"order-{offset}",
        "payload": {"offset": offset},
    }


def _completed_event(event_id: str) -> dict:
    return {
        "event_id": event_id,
        "event_type": "BATCH_COMPLETED",
        "platform": "shopify",
        "shop_id": "shop-1",
        "batch_id": "batch-1",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "expected_count": 2,
        "checksum_algorithm": "sha256",
        "checksum": "0" * 64,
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
        commit_started = getattr(self, "commit_started", None)
        if commit_started is not None:
            commit_started.set()
        commit_release = getattr(self, "commit_release", None)
        if commit_release is not None:
            await commit_release.wait()
        self.commits.append(offsets)

    def pause(self, *partitions):
        self.actions.append(("pause", set(partitions)))

    def resume(self, *partitions):
        self.actions.append(("resume", set(partitions)))


def _record(offset: int, value=None):
    return SimpleNamespace(
        topic="order.snapshot.v1",
        partition=0,
        offset=offset,
        value=value or _event(f"event-{offset}"),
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


def test_contiguous_lines_use_batch_callback_and_controls_preserve_order():
    async def scenario():
        _FakeConsumer.records = [
            _record(1, _event("start")),
            _record(2, _line_event(1)),
            _record(3, _line_event(2)),
            _record(4, _completed_event("complete")),
        ]
        calls = []

        async def process(event, metadata):
            calls.append(("single", event.event_type, metadata["offset"]))

        async def process_batch(records):
            calls.append(
                (
                    "batch",
                    [event.line_no for event, _ in records],
                    [metadata["offset"] for _, metadata in records],
                )
            )

        consumer = consumer_module.KafkaOrderConsumer(
            _settings(microbatch_size=250), process, process_batch=process_batch
        )
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await _wait_until(
            lambda: bool(fake.commits)
            and fake.commits[-1][_FakeConsumer.partition] == 5
        )

        assert calls == [
            ("single", "BATCH_STARTED", 1),
            ("batch", [1, 2], [2, 3]),
            ("single", "BATCH_COMPLETED", 4),
        ]
        await consumer.stop()

    asyncio.run(scenario())


def test_microbatch_offsets_commit_only_after_batch_callback_returns():
    async def scenario():
        _FakeConsumer.records = [
            _record(10, _line_event(1)),
            _record(11, _line_event(2)),
        ]
        entered = asyncio.Event()
        release = asyncio.Event()

        async def process(event, metadata):
            raise AssertionError("line microbatch must not use the single callback")

        async def process_batch(records):
            assert [metadata["offset"] for _, metadata in records] == [10, 11]
            entered.set()
            await release.wait()

        consumer = consumer_module.KafkaOrderConsumer(
            _settings(microbatch_flush_timeout_ms=1),
            process,
            process_batch=process_batch,
        )
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await entered.wait()
        assert fake.commits == []

        release.set()
        await _wait_until(lambda: bool(fake.commits))
        assert fake.commits[-1][_FakeConsumer.partition] == 12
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


def test_database_failure_before_commit_leaves_offset_uncommitted_for_replay():
    async def scenario():
        _FakeConsumer.records = [_record(15)]
        attempted = asyncio.Event()

        async def process(event, metadata):
            attempted.set()
            raise ConnectionError("database unavailable before transaction commit")

        consumer = consumer_module.KafkaOrderConsumer(_settings(), process)
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await attempted.wait()
        await _wait_until(
            lambda: _FakeConsumer.partition in consumer._failed_partitions
        )

        assert fake.commits == []
        await consumer.stop()

    asyncio.run(scenario())


def test_process_exit_after_database_commit_replays_idempotently_before_offset_commit():
    async def scenario():
        record = _record(25)
        _FakeConsumer.records = [record]
        persisted_event_ids = set()
        processing_attempts = 0

        async def process(event, metadata):
            nonlocal processing_attempts
            processing_attempts += 1
            persisted_event_ids.add(event.event_id)

        first_consumer = consumer_module.KafkaOrderConsumer(_settings(), process)
        await first_consumer.start()
        first_fake = _FakeConsumer.instances[0]
        first_fake.commit_started = asyncio.Event()
        first_fake.commit_release = asyncio.Event()
        await first_fake.commit_started.wait()

        assert persisted_event_ids == {"event-25"}
        assert first_fake.commits == []

        first_consumer._consume_task.cancel()
        for task in first_consumer._processor_tasks:
            task.cancel()
        await asyncio.gather(
            first_consumer._consume_task,
            *first_consumer._processor_tasks,
            return_exceptions=True,
        )
        await first_fake.stop()

        _FakeConsumer.records = [record]
        second_consumer = consumer_module.KafkaOrderConsumer(_settings(), process)
        await second_consumer.start()
        second_fake = _FakeConsumer.instances[1]
        await _wait_until(lambda: len(second_fake.commits) == 1)

        assert persisted_event_ids == {"event-25"}
        assert processing_attempts == 2
        assert second_fake.commits[0][_FakeConsumer.partition] == 26
        await second_consumer.stop()

    asyncio.run(scenario())


def test_rebalance_during_slow_processing_waits_then_commits_revoked_partition():
    async def scenario():
        _FakeConsumer.records = [_record(30)]
        entered = asyncio.Event()
        release = asyncio.Event()

        async def process(event, metadata):
            entered.set()
            await release.wait()

        consumer = consumer_module.KafkaOrderConsumer(
            _settings(processor_concurrency=1), process
        )
        await consumer.start()
        fake = _FakeConsumer.instances[0]
        await entered.wait()

        revoke = asyncio.create_task(
            fake.listener.on_partitions_revoked({_FakeConsumer.partition})
        )
        await asyncio.sleep(0)
        assert not revoke.done()
        assert fake.commits == []

        release.set()
        await revoke

        assert fake.commits == [{_FakeConsumer.partition: 31}]
        assert _FakeConsumer.partition not in consumer._partition_states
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
