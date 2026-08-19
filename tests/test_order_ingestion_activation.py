import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import (
    ActiveOrderSnapshot,
    IngestionEvent,
    OrderSnapshot,
    OrderSnapshotLine,
    OutboxEvent,
)
from src.engine.dao import get_active_order_snapshot
from src.ingestion.contracts import BatchCompleted, BatchStarted, OrderLine, snapshot_checksum
from src.ingestion.service import process_event


def _require_database() -> None:
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")


def _run(scenario) -> None:
    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()


def _metadata(offset: int) -> dict[str, int | str]:
    return {"topic": "order.snapshot.v1", "partition": 3, "offset": offset}


def _started(token: str, batch: str) -> BatchStarted:
    return BatchStarted(
        event_id=f"start-{batch}-{token}",
        event_type="BATCH_STARTED",
        platform="shopify",
        shop_id=f"shop-{token}",
        batch_id=f"batch-{batch}-{token}",
        occurred_at=datetime.now(timezone.utc),
        expected_count=2,
    )


def _line(started: BatchStarted, line_no: int) -> OrderLine:
    return OrderLine(
        event_id=f"line-{started.batch_id}-{line_no}",
        event_type="ORDER_LINE",
        platform=started.platform,
        shop_id=started.shop_id,
        batch_id=started.batch_id,
        occurred_at=started.occurred_at,
        line_no=line_no,
        order_id=f"{started.batch_id}-order-{line_no}",
        payload={"sku": f"sku-{line_no}", "quantity": line_no},
    )


def _completed(
    started: BatchStarted,
    lines: list[OrderLine],
    *,
    event_id: str | None = None,
    checksum: str | None = None,
) -> BatchCompleted:
    return BatchCompleted(
        event_id=event_id or f"complete-{started.batch_id}",
        event_type="BATCH_COMPLETED",
        platform=started.platform,
        shop_id=started.shop_id,
        batch_id=started.batch_id,
        occurred_at=started.occurred_at,
        expected_count=started.expected_count,
        checksum_algorithm="sha256",
        checksum=checksum or snapshot_checksum(lines),
    )


async def _complete_valid_batch(started: BatchStarted, offset: int) -> str:
    lines = [_line(started, line_no) for line_no in (1, 2)]
    result = await process_event(started, _metadata(offset))
    for line_offset, line in enumerate(lines, start=offset + 1):
        await process_event(line, _metadata(line_offset))
    completed = await process_event(_completed(started, lines), _metadata(offset + 3))
    assert completed.ready is True
    assert completed.snapshot_id == result.snapshot_id
    assert result.snapshot_id is not None
    return result.snapshot_id


async def _cleanup(token: str) -> None:
    snapshots = await (
        OrderSnapshot.select().where(OrderSnapshot.shop_id == f"shop-{token}").aio_execute()
    )
    snapshot_ids = [snapshot.id for snapshot in snapshots]
    await (
        ActiveOrderSnapshot.delete()
        .where(ActiveOrderSnapshot.shop_id == f"shop-{token}")
        .aio_execute()
    )
    if snapshot_ids:
        await OutboxEvent.delete().where(OutboxEvent.aggregate_id.in_(snapshot_ids)).aio_execute()
        await (
            OrderSnapshotLine.delete()
            .where(OrderSnapshotLine.snapshot_id.in_(snapshot_ids))
            .aio_execute()
        )
        await OrderSnapshot.delete().where(OrderSnapshot.id.in_(snapshot_ids)).aio_execute()
    await IngestionEvent.delete().where(IngestionEvent.event_id.contains(token)).aio_execute()


def test_incomplete_and_invalid_batches_never_replace_active_snapshot():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        first = _started(token, "first")
        incomplete = _started(token, "incomplete")
        invalid = _started(token, "invalid")
        try:
            first_snapshot_id = await _complete_valid_batch(first, 100)

            await process_event(incomplete, _metadata(110))
            active = await get_active_order_snapshot(first.platform, first.shop_id)
            assert active is not None
            assert active.id == first_snapshot_id

            invalid_lines = [_line(invalid, line_no) for line_no in (1, 2)]
            await process_event(invalid, _metadata(120))
            for offset, line in enumerate(invalid_lines, start=121):
                await process_event(line, _metadata(offset))
            result = await process_event(
                _completed(invalid, invalid_lines, checksum="f" * 64),
                _metadata(123),
            )

            active = await get_active_order_snapshot(first.platform, first.shop_id)
            assert result.ready is False
            assert active is not None
            assert active.id == first_snapshot_id
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_two_valid_batches_move_active_pointer_to_second():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        first = _started(token, "first")
        second = _started(token, "second")
        try:
            first_snapshot_id = await _complete_valid_batch(first, 200)
            active = await get_active_order_snapshot(first.platform, first.shop_id)
            assert active is not None
            assert active.id == first_snapshot_id

            second_snapshot_id = await _complete_valid_batch(second, 210)
            active = await get_active_order_snapshot(second.platform, second.shop_id)
            assert active is not None
            assert active.id == second_snapshot_id
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_duplicate_completion_creates_one_snapshot_ready_outbox_event():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token, "duplicate")
        lines = [_line(started, line_no) for line_no in (1, 2)]
        completed = _completed(started, lines)
        retry = _completed(started, lines, event_id=f"retry-complete-{token}")
        try:
            await process_event(started, _metadata(300))
            for offset, line in enumerate(lines, start=301):
                await process_event(line, _metadata(offset))
            first = await process_event(completed, _metadata(303))
            second = await process_event(retry, _metadata(304))

            events = await (
                OutboxEvent.select()
                .where(
                    OutboxEvent.aggregate_id == first.snapshot_id,
                    OutboxEvent.event_type == "SNAPSHOT_READY",
                )
                .aio_execute()
            )
            assert first.ready is True
            assert second.ready is True
            assert len(events) == 1
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_active_lookup_rejects_non_ready_snapshot():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token, "receiving")
        try:
            result = await process_event(started, _metadata(400))
            assert result.snapshot_id is not None
            await ActiveOrderSnapshot.aio_create(
                platform=started.platform,
                shop_id=started.shop_id,
                snapshot_id=result.snapshot_id,
            )

            assert await get_active_order_snapshot(started.platform, started.shop_id) is None
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)
