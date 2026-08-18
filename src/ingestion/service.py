"""Transactional persistence and state transitions for order snapshot events."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Mapping, Sequence

from loguru import logger as log

from src.config import get_settings
from src.database import get_ops_database
from src.engine import dao
from src.ingestion.contracts import BatchCompleted, BatchStarted, OrderLine, snapshot_checksum
from src.utils import generate_id


@dataclass(frozen=True)
class ProcessResult:
    duplicate: bool
    snapshot_id: str | None
    ready: bool


def _naive_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


async def process_event(
    event: BatchStarted | OrderLine | BatchCompleted,
    metadata: Mapping[str, object],
) -> ProcessResult:
    """Persist one validated event in one PostgreSQL transaction."""
    topic = str(metadata["topic"])
    partition = int(metadata["partition"])
    offset = int(metadata["offset"])

    database = get_ops_database()
    async with database.aio_atomic():
        inserted = await dao.insert_ingestion_event(
            event.event_id,
            topic,
            partition,
            offset,
        )
        if not inserted:
            log.bind(
                event_id=event.event_id,
                topic=topic,
                partition=partition,
                offset=offset,
            ).info("Kafka order event deduplicated")
            return ProcessResult(duplicate=True, snapshot_id=None, ready=False)

        snapshot = await dao.lock_order_snapshot(event.platform, event.shop_id, event.batch_id)

        if isinstance(event, BatchStarted):
            if snapshot is None:
                candidate_id = generate_id("snapshot_")
                deadline_at = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(
                    seconds=get_settings().kafka.batch_deadline_seconds
                )
                await dao.insert_order_snapshot(
                    snapshot_id=candidate_id,
                    platform=event.platform,
                    shop_id=event.shop_id,
                    batch_id=event.batch_id,
                    expected_count=event.expected_count,
                    deadline_at=deadline_at,
                )
                snapshot = await dao.lock_order_snapshot(
                    event.platform, event.shop_id, event.batch_id
                )
                log.bind(
                    snapshot_id=candidate_id,
                    platform=event.platform,
                    shop_id=event.shop_id,
                    batch_id=event.batch_id,
                    snapshot_state="RECEIVING",
                ).info("Order snapshot state changed")
            assert snapshot is not None
            return ProcessResult(
                duplicate=False,
                snapshot_id=snapshot.id,
                ready=snapshot.status in {"READY", "TRIGGERED"},
            )

        if isinstance(event, OrderLine):
            if snapshot is None:
                return ProcessResult(duplicate=False, snapshot_id=None, ready=False)
            if snapshot.status == "RECEIVING":
                line_inserted = await dao.insert_order_snapshot_line(
                    snapshot_id=snapshot.id,
                    line_no=event.line_no,
                    order_id=event.order_id,
                    payload=event.payload,
                )
                if line_inserted:
                    await dao.increment_snapshot_received_count(snapshot.id)
            return ProcessResult(
                duplicate=False,
                snapshot_id=snapshot.id,
                ready=snapshot.status in {"READY", "TRIGGERED"},
            )

        if snapshot is None:
            candidate_id = generate_id("snapshot_")
            await dao.insert_order_snapshot(
                snapshot_id=candidate_id,
                platform=event.platform,
                shop_id=event.shop_id,
                batch_id=event.batch_id,
                expected_count=event.expected_count,
                deadline_at=datetime.now(timezone.utc).replace(tzinfo=None),
            )
            snapshot = await dao.lock_order_snapshot(event.platform, event.shop_id, event.batch_id)

        assert snapshot is not None
        if snapshot.status != "RECEIVING":
            return ProcessResult(
                duplicate=False,
                snapshot_id=snapshot.id,
                ready=snapshot.status in {"READY", "TRIGGERED"},
            )

        await dao.set_snapshot_verifying(snapshot.id)
        persisted_rows = await dao.read_order_snapshot_lines(snapshot.id)
        persisted_lines = [
            OrderLine(
                event_id=f"persisted-{snapshot.id}-{row['line_no']}",
                event_type="ORDER_LINE",
                platform=snapshot.platform,
                shop_id=snapshot.shop_id,
                batch_id=snapshot.batch_id,
                occurred_at=event.occurred_at,
                line_no=row["line_no"],
                order_id=row["order_id"],
                payload=row["payload"],
            )
            for row in persisted_rows
        ]
        actual_checksum = snapshot_checksum(persisted_lines)
        valid = (
            snapshot.expected_count == event.expected_count
            and snapshot.received_count == event.expected_count
            and len(persisted_lines) == event.expected_count
            and actual_checksum == event.checksum
        )
        status = "READY" if valid else "INVALID"
        await dao.finish_snapshot_validation(
            snapshot.id,
            status=status,
            expected_checksum=event.checksum,
            actual_checksum=actual_checksum,
        )
        if valid:
            await dao.activate_ready_order_snapshot(snapshot.id)
        log.bind(
            snapshot_id=snapshot.id,
            platform=snapshot.platform,
            shop_id=snapshot.shop_id,
            batch_id=snapshot.batch_id,
            snapshot_state=status,
            expected_count=snapshot.expected_count,
            received_count=snapshot.received_count,
        ).info("Order snapshot state changed")
        return ProcessResult(duplicate=False, snapshot_id=snapshot.id, ready=valid)


async def process_event_batch(
    records: Sequence[
        tuple[BatchStarted | OrderLine | BatchCompleted, Mapping[str, object]]
    ],
) -> list[ProcessResult]:
    """Persist one contiguous ORDER_LINE microbatch in one transaction.

    Control events deliberately remain on ``process_event`` so their transaction and
    ordering behavior stays unchanged.
    """
    if not records:
        return []
    if not all(isinstance(event, OrderLine) for event, _ in records):
        return [await process_event(event, metadata) for event, metadata in records]

    line_records = [(event, metadata) for event, metadata in records]
    scope = {
        (event.platform, event.shop_id, event.batch_id) for event, _ in line_records
    }
    if len(scope) != 1:
        return [await process_event(event, metadata) for event, metadata in line_records]

    inbox_rows = [
        (
            event.event_id,
            str(metadata["topic"]),
            int(metadata["partition"]),
            int(metadata["offset"]),
        )
        for event, metadata in line_records
    ]
    database = get_ops_database()
    async with database.aio_atomic():
        inserted_counts = Counter(await dao.insert_ingestion_events(inbox_rows))
        inserted: list[bool] = []
        for row in inbox_rows:
            is_inserted = inserted_counts[row] > 0
            inserted.append(is_inserted)
            if is_inserted:
                inserted_counts[row] -= 1

        platform, shop_id, batch_id = next(iter(scope))
        snapshot = await dao.lock_order_snapshot(platform, shop_id, batch_id)
        if snapshot is not None and snapshot.status == "RECEIVING":
            inserted_line_count = await dao.insert_order_snapshot_lines(
                snapshot_id=snapshot.id,
                lines=[
                    (event.line_no, event.order_id, event.payload)
                    for (event, _), event_inserted in zip(line_records, inserted)
                    if event_inserted
                ],
            )
            if inserted_line_count:
                await dao.increment_snapshot_received_count_by(
                    snapshot.id, inserted_line_count
                )

        snapshot_id = snapshot.id if snapshot is not None else None
        ready = snapshot is not None and snapshot.status in {"READY", "TRIGGERED"}
        return [
            ProcessResult(
                duplicate=not event_inserted,
                snapshot_id=snapshot_id if event_inserted else None,
                ready=ready if event_inserted else False,
            )
            for event_inserted in inserted
        ]


async def expire_incomplete_snapshots(now: datetime) -> int:
    """Expire stale receiving snapshots without touching terminal snapshots."""
    return await dao.expire_receiving_order_snapshots(_naive_utc(now))


__all__ = [
    "ProcessResult",
    "process_event",
    "process_event_batch",
    "expire_incomplete_snapshots",
]
