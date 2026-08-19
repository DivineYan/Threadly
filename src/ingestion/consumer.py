"""Kafka order-event consumption with bounded backpressure and safe commits."""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
import json
from typing import Any, Awaitable, Callable

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from loguru import logger as log

from src.config import KafkaSettings
from src.ingestion.contracts import BatchCompleted, BatchStarted, OrderLine, parse_event


Event = BatchStarted | OrderLine | BatchCompleted
Processor = Callable[[Event, dict[str, str | int]], Awaitable[Any]]
BatchProcessor = Callable[
    [list[tuple[Event, dict[str, str | int]]]], Awaitable[Any]
]


@dataclass
class _TrackedRecord:
    topic_partition: TopicPartition
    record: Any
    event: Event | None = None
    completed: bool = False
    succeeded: bool = False

    @property
    def offset(self) -> int:
        return int(self.record.offset)


@dataclass
class _PartitionState:
    records: deque[_TrackedRecord] = field(default_factory=deque)
    processing: int = 0
    drained: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self) -> None:
        self.drained.set()


@dataclass
class _QueuedBatch:
    topic_partition: TopicPartition
    records: list[_TrackedRecord]


@dataclass
class _PendingBatch:
    records: list[_TrackedRecord]
    scope: tuple[str, str, str]
    opened_at: float


class _RebalanceListener(ConsumerRebalanceListener):
    def __init__(self, owner: "KafkaOrderConsumer") -> None:
        self._owner = owner

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        await self._owner._on_partitions_revoked(set(revoked))

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        self._owner._on_partitions_assigned(set(assigned))


class KafkaOrderConsumer:
    """Consume validated order events without committing unfinished offsets."""

    def __init__(
        self,
        settings: KafkaSettings,
        process_event: Processor,
        *,
        process_batch: BatchProcessor | None = None,
    ) -> None:
        self.settings = settings
        self.process_event = process_event
        self.process_batch = process_batch
        self._queue: asyncio.Queue[_QueuedBatch] = asyncio.Queue(
            maxsize=settings.queue_capacity
        )
        self._consumer: AIOKafkaConsumer | None = None
        self._consume_task: asyncio.Task[None] | None = None
        self._processor_tasks: list[asyncio.Task[None]] = []
        self._stopping = asyncio.Event()
        self._commit_lock = asyncio.Lock()
        self._partition_states: dict[TopicPartition, _PartitionState] = {}
        self._partition_locks: dict[TopicPartition, asyncio.Lock] = {}
        self._pending_batches: dict[TopicPartition, _PendingBatch] = {}
        self._backpressure_paused: set[TopicPartition] = set()
        self._failed_partitions: set[TopicPartition] = set()
        self._revoking_partitions: set[TopicPartition] = set()

    async def start(self) -> None:
        if self._consumer is not None:
            return
        self._stopping.clear()
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.settings.bootstrap_servers,
            group_id=self.settings.group_id,
            enable_auto_commit=False,
            max_poll_records=self.settings.poll_records,
        )
        consumer.subscribe(
            topics=(self.settings.topic,),
            listener=_RebalanceListener(self),
        )
        try:
            await consumer.start()
        except BaseException:
            await consumer.stop()
            raise
        self._consumer = consumer
        self._processor_tasks = [
            asyncio.create_task(self._processor_loop())
            for _ in range(self.settings.processor_concurrency)
        ]
        self._consume_task = asyncio.create_task(self._consume_loop())
        log.info(
            "Kafka order consumer started topic={} group={} processors={}",
            self.settings.topic,
            self.settings.group_id,
            self.settings.processor_concurrency,
        )

    async def stop(self) -> None:
        consumer = self._consumer
        if consumer is None:
            return

        self._stopping.set()
        assigned = set(consumer.assignment())
        self._revoking_partitions.update(assigned)
        self._pause(assigned)

        if self._consume_task is not None:
            await self._consume_task
            self._consume_task = None

        await self._queue.join()
        await self._commit_ready(assigned)

        for task in self._processor_tasks:
            task.cancel()
        if self._processor_tasks:
            await asyncio.gather(*self._processor_tasks, return_exceptions=True)
        self._processor_tasks.clear()

        await consumer.stop()
        self._consumer = None
        self._partition_states.clear()
        self._partition_locks.clear()
        self._pending_batches.clear()
        self._backpressure_paused.clear()
        self._failed_partitions.clear()
        self._revoking_partitions.clear()
        log.info("Kafka order consumer stopped")

    async def _consume_loop(self) -> None:
        assert self._consumer is not None
        try:
            while not self._stopping.is_set():
                try:
                    batches = await self._consumer.getmany(
                        timeout_ms=self.settings.microbatch_flush_timeout_ms,
                        max_records=self.settings.poll_records,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    if self._stopping.is_set():
                        break
                    log.exception("Kafka order poll failed")
                    await asyncio.sleep(1)
                    continue

                for topic_partition, records in batches.items():
                    if not records:
                        continue
                    for record in records:
                        if self._stopping.is_set():
                            return
                        await self._accept(topic_partition, record)
                    self._log_lag(topic_partition, records[-1])
                await self._flush_expired_batches()
        finally:
            await self._flush_pending_batches(set(self._pending_batches))

    def _log_lag(self, topic_partition: TopicPartition, record: Any) -> None:
        consumer = self._consumer
        highwater = getattr(consumer, "highwater", None)
        if not callable(highwater):
            return
        end_offset = highwater(topic_partition)
        if end_offset is None:
            return
        lag = max(0, int(end_offset) - int(record.offset) - 1)
        log.bind(
            topic=topic_partition.topic,
            partition=topic_partition.partition,
            offset=int(record.offset),
            highwater=int(end_offset),
            lag=lag,
        ).info("Kafka order consumer lag")

    async def _accept(self, topic_partition: TopicPartition, record: Any) -> None:
        state = self._partition_states.setdefault(topic_partition, _PartitionState())
        tracked = _TrackedRecord(topic_partition=topic_partition, record=record)
        state.records.append(tracked)
        state.processing += 1
        state.drained.clear()
        try:
            tracked.event = self._decode_event(record.value)
        except Exception:
            await self._flush_pending_batch(topic_partition)
            await self._queue.put(_QueuedBatch(topic_partition, [tracked]))
            self._apply_backpressure()
            return

        if isinstance(tracked.event, OrderLine) and self.process_batch is not None:
            scope = (
                tracked.event.platform,
                tracked.event.shop_id,
                tracked.event.batch_id,
            )
            pending = self._pending_batches.get(topic_partition)
            if pending is not None and pending.scope != scope:
                await self._flush_pending_batch(topic_partition)
                pending = None
            if pending is None:
                pending = _PendingBatch(
                    records=[], scope=scope, opened_at=asyncio.get_running_loop().time()
                )
                self._pending_batches[topic_partition] = pending
            pending.records.append(tracked)
            if len(pending.records) >= self.settings.microbatch_size:
                await self._flush_pending_batch(topic_partition)
        else:
            await self._flush_pending_batch(topic_partition)
            await self._queue.put(_QueuedBatch(topic_partition, [tracked]))
        self._apply_backpressure()

    async def _flush_pending_batch(self, topic_partition: TopicPartition) -> None:
        pending = self._pending_batches.pop(topic_partition, None)
        if pending is not None and pending.records:
            await self._queue.put(_QueuedBatch(topic_partition, pending.records))

    async def _flush_pending_batches(
        self, partitions: set[TopicPartition]
    ) -> None:
        for topic_partition in partitions:
            await self._flush_pending_batch(topic_partition)

    async def _flush_expired_batches(self) -> None:
        now = asyncio.get_running_loop().time()
        timeout = self.settings.microbatch_flush_timeout_ms / 1000
        expired = {
            topic_partition
            for topic_partition, pending in self._pending_batches.items()
            if now - pending.opened_at >= timeout
        }
        await self._flush_pending_batches(expired)

    async def _processor_loop(self) -> None:
        while True:
            batch = await self._queue.get()
            succeeded = False
            try:
                partition_lock = self._partition_locks.setdefault(
                    batch.topic_partition, asyncio.Lock()
                )
                async with partition_lock:
                    records = [
                        (
                            tracked.event
                            if tracked.event is not None
                            else self._decode_event(tracked.record.value),
                            {
                                "topic": str(tracked.record.topic),
                                "partition": int(tracked.record.partition),
                                "offset": tracked.offset,
                            },
                        )
                        for tracked in batch.records
                    ]
                    if self.process_batch is not None and all(
                        isinstance(event, OrderLine) for event, _ in records
                    ):
                        await self.process_batch(records)
                    else:
                        for event, metadata in records:
                            await self.process_event(event, metadata)
                    succeeded = True
            except asyncio.CancelledError:
                raise
            except Exception:
                first = batch.records[0]
                last = batch.records[-1]
                log.exception(
                    "Kafka order event batch failed topic={} partition={} offsets={}-{}",
                    first.record.topic,
                    first.record.partition,
                    first.offset,
                    last.offset,
                )
            finally:
                await self._complete_batch(batch, succeeded)
                self._queue.task_done()
                self._apply_backpressure()

    @staticmethod
    def _decode_event(value: Any) -> Event:
        if isinstance(value, bytes):
            value = json.loads(value.decode("utf-8"))
        elif isinstance(value, str):
            value = json.loads(value)
        if not isinstance(value, dict):
            raise ValueError("Kafka order event value must be a JSON object")
        return parse_event(value)

    async def _complete_batch(self, batch: _QueuedBatch, succeeded: bool) -> None:
        state = self._partition_states[batch.topic_partition]
        for tracked in batch.records:
            tracked.completed = True
            tracked.succeeded = succeeded
        state.processing -= len(batch.records)
        if state.processing == 0:
            state.drained.set()

        if not succeeded:
            self._failed_partitions.add(batch.topic_partition)
            self._pause({batch.topic_partition})
        await self._commit_ready({batch.topic_partition})

    async def _commit_ready(self, partitions: set[TopicPartition]) -> None:
        consumer = self._consumer
        if consumer is None:
            return
        async with self._commit_lock:
            for topic_partition in partitions:
                state = self._partition_states.get(topic_partition)
                if state is None:
                    continue
                ready_count = 0
                commit_offset: int | None = None
                for tracked in state.records:
                    if not tracked.completed or not tracked.succeeded:
                        break
                    ready_count += 1
                    commit_offset = tracked.offset + 1
                if commit_offset is None:
                    continue
                try:
                    await consumer.commit({topic_partition: commit_offset})
                except Exception:
                    log.exception(
                        "Kafka offset commit failed topic={} partition={} offset={}",
                        topic_partition.topic,
                        topic_partition.partition,
                        commit_offset,
                    )
                    continue
                for _ in range(ready_count):
                    state.records.popleft()

    def _apply_backpressure(self) -> None:
        consumer = self._consumer
        if consumer is None:
            return
        assigned = set(consumer.assignment())
        buffered_records = sum(
            state.processing for state in self._partition_states.values()
        )
        if buffered_records >= self.settings.pause_high_watermark:
            to_pause = assigned - self._backpressure_paused
            self._pause(to_pause)
            self._backpressure_paused.update(to_pause)
            return
        if buffered_records <= self.settings.resume_low_watermark:
            to_resume = (
                self._backpressure_paused
                & assigned
                - self._failed_partitions
                - self._revoking_partitions
            )
            if to_resume:
                consumer.resume(*to_resume)
                self._backpressure_paused.difference_update(to_resume)

    def _pause(self, partitions: set[TopicPartition]) -> None:
        if self._consumer is not None and partitions:
            self._consumer.pause(*partitions)

    async def _on_partitions_revoked(self, partitions: set[TopicPartition]) -> None:
        self._revoking_partitions.update(partitions)
        self._pause(partitions)
        await self._flush_pending_batches(partitions)
        drain_events = [
            state.drained
            for topic_partition in partitions
            if (state := self._partition_states.get(topic_partition)) is not None
        ]
        if drain_events:
            await asyncio.gather(*(event.wait() for event in drain_events))
        await self._commit_ready(partitions)
        for topic_partition in partitions:
            self._partition_states.pop(topic_partition, None)
            self._partition_locks.pop(topic_partition, None)
            self._pending_batches.pop(topic_partition, None)
        self._backpressure_paused.difference_update(partitions)
        self._failed_partitions.difference_update(partitions)
        self._revoking_partitions.difference_update(partitions)

    def _on_partitions_assigned(self, partitions: set[TopicPartition]) -> None:
        self._backpressure_paused.difference_update(partitions)
        self._failed_partitions.difference_update(partitions)
        self._revoking_partitions.difference_update(partitions)
        self._apply_backpressure()


__all__ = ["KafkaOrderConsumer"]
