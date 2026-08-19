import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import IngestionEvent, OrderSnapshot, OrderSnapshotLine
from src.ingestion.contracts import BatchCompleted, BatchStarted, OrderLine, snapshot_checksum
from src.ingestion.service import expire_incomplete_snapshots, process_event, process_event_batch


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
    return {"topic": "order.snapshot.v1", "partition": 0, "offset": offset}


def _started(token: str, expected_count: int = 3) -> BatchStarted:
    return BatchStarted(
        event_id=f"start-{token}",
        event_type="BATCH_STARTED",
        platform="shopify",
        shop_id=f"shop-{token}",
        batch_id=f"batch-{token}",
        occurred_at=datetime.now(timezone.utc),
        expected_count=expected_count,
    )


def _line(started: BatchStarted, line_no: int, *, event_id: str | None = None) -> OrderLine:
    return OrderLine(
        event_id=event_id or f"line-{started.batch_id}-{line_no}",
        event_type="ORDER_LINE",
        platform=started.platform,
        shop_id=started.shop_id,
        batch_id=started.batch_id,
        occurred_at=started.occurred_at,
        line_no=line_no,
        order_id=f"order-{line_no}",
        payload={"sku": f"sku-{line_no}", "quantity": line_no},
    )


def _completed(
    started: BatchStarted,
    lines: list[OrderLine],
    *,
    checksum: str | None = None,
    expected_count: int | None = None,
) -> BatchCompleted:
    return BatchCompleted(
        event_id=f"complete-{started.batch_id}",
        event_type="BATCH_COMPLETED",
        platform=started.platform,
        shop_id=started.shop_id,
        batch_id=started.batch_id,
        occurred_at=started.occurred_at,
        expected_count=expected_count or started.expected_count,
        checksum_algorithm="sha256",
        checksum=checksum or snapshot_checksum(lines),
    )


async def _cleanup(token: str) -> None:
    snapshots = await (
        OrderSnapshot.select().where(OrderSnapshot.shop_id == f"shop-{token}").aio_execute()
    )
    snapshot_ids = [snapshot.id for snapshot in snapshots]
    if snapshot_ids:
        await (
            OrderSnapshotLine.delete()
            .where(OrderSnapshotLine.snapshot_id.in_(snapshot_ids))
            .aio_execute()
        )
        await OrderSnapshot.delete().where(OrderSnapshot.id.in_(snapshot_ids)).aio_execute()
    await IngestionEvent.delete().where(IngestionEvent.event_id.contains(token)).aio_execute()


def test_repeated_event_id_is_persisted_once():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        event = _started(token)
        try:
            first = await process_event(event, _metadata(1))
            second = await process_event(event, _metadata(1))

            inbox = await (
                IngestionEvent.select()
                .where(IngestionEvent.event_id == event.event_id)
                .aio_execute()
            )
            snapshots = await (
                OrderSnapshot.select().where(OrderSnapshot.shop_id == event.shop_id).aio_execute()
            )
            assert first.duplicate is False
            assert second.duplicate is True
            assert len(inbox) == 1
            assert len(snapshots) == 1
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_repeated_logical_line_does_not_increase_received_count():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token)
        first_line = _line(started, 1)
        repeated_line = first_line.model_copy(update={"event_id": f"retry-{token}"})
        try:
            started_result = await process_event(started, _metadata(10))
            await process_event(first_line, _metadata(11))
            repeated_result = await process_event(repeated_line, _metadata(12))

            snapshot = await OrderSnapshot.aio_get(OrderSnapshot.id == started_result.snapshot_id)
            lines = await (
                OrderSnapshotLine.select()
                .where(OrderSnapshotLine.snapshot_id == snapshot.id)
                .aio_execute()
            )
            assert repeated_result.duplicate is False
            assert snapshot.received_count == 1
            assert len(lines) == 1
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_line_microbatch_persists_unique_inbox_and_lines_once():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token)
        lines = [_line(started, line_no) for line_no in (1, 2, 3)]
        repeated_line = lines[0].model_copy(update={"event_id": f"retry-{token}"})
        delivered_lines = [lines[0], repeated_line, *lines[1:]]
        records = [
            (line, _metadata(offset))
            for offset, line in enumerate(delivered_lines, start=501)
        ]
        try:
            started_result = await process_event(started, _metadata(500))
            first = await process_event_batch(records)
            second = await process_event_batch(records)

            snapshot = await OrderSnapshot.aio_get(
                OrderSnapshot.id == started_result.snapshot_id
            )
            persisted_lines = await (
                OrderSnapshotLine.select()
                .where(OrderSnapshotLine.snapshot_id == snapshot.id)
                .aio_execute()
            )
            inbox = await (
                IngestionEvent.select()
                .where(
                    IngestionEvent.event_id.in_(
                        [line.event_id for line in delivered_lines]
                    )
                )
                .aio_execute()
            )
            assert [result.duplicate for result in first] == [False] * 4
            assert [result.duplicate for result in second] == [True] * 4
            assert snapshot.received_count == 3
            assert len(persisted_lines) == 3
            assert len(inbox) == 4
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_completed_event_without_started_batch_creates_invalid_snapshot():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token)
        completed = _completed(started, [], checksum="0" * 64)
        try:
            result = await process_event(completed, _metadata(20))

            snapshot = await OrderSnapshot.aio_get(OrderSnapshot.id == result.snapshot_id)
            assert result.ready is False
            assert snapshot.status == "INVALID"
            assert snapshot.received_count == 0
            assert snapshot.expected_checksum == "0" * 64
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_complete_batch_with_matching_count_and_checksum_becomes_ready():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token)
        lines = [_line(started, line_no) for line_no in (1, 2, 3)]
        completed = _completed(started, lines)
        try:
            await process_event(started, _metadata(30))
            for offset, line in enumerate(reversed(lines), start=31):
                await process_event(line, _metadata(offset))
            result = await process_event(completed, _metadata(34))

            snapshot = await OrderSnapshot.aio_get(OrderSnapshot.id == result.snapshot_id)
            assert result.ready is True
            assert snapshot.status == "READY"
            assert snapshot.received_count == 3
            assert snapshot.actual_checksum == snapshot.expected_checksum == completed.checksum
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


@pytest.mark.parametrize("invalid_case", ["missing_line", "bad_checksum"])
def test_incomplete_or_badly_signed_batch_becomes_invalid(invalid_case):
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        started = _started(token)
        all_lines = [_line(started, line_no) for line_no in (1, 2, 3)]
        persisted_lines = all_lines[:2] if invalid_case == "missing_line" else all_lines
        checksum = snapshot_checksum(all_lines) if invalid_case == "missing_line" else "f" * 64
        completed = _completed(started, all_lines, checksum=checksum)
        try:
            await process_event(started, _metadata(40))
            for offset, line in enumerate(persisted_lines, start=41):
                await process_event(line, _metadata(offset))
            result = await process_event(completed, _metadata(44))

            snapshot = await OrderSnapshot.aio_get(OrderSnapshot.id == result.snapshot_id)
            assert result.ready is False
            assert snapshot.status == "INVALID"
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)


def test_expiry_only_transitions_stale_receiving_snapshots():
    _require_database()

    async def scenario():
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        common = {
            "platform": "shopify",
            "shop_id": f"shop-{token}",
            "expected_count": 1,
        }
        try:
            stale = await OrderSnapshot.aio_create(
                id=f"snapshot-stale-{token}",
                batch_id=f"batch-stale-{token}",
                deadline_at=now - timedelta(seconds=1),
                status="RECEIVING",
                **common,
            )
            fresh = await OrderSnapshot.aio_create(
                id=f"snapshot-fresh-{token}",
                batch_id=f"batch-fresh-{token}",
                deadline_at=now + timedelta(seconds=60),
                status="RECEIVING",
                **common,
            )
            ready = await OrderSnapshot.aio_create(
                id=f"snapshot-ready-{token}",
                batch_id=f"batch-ready-{token}",
                deadline_at=now - timedelta(seconds=1),
                status="READY",
                **common,
            )

            assert await expire_incomplete_snapshots(now) == 1
            stale_status = await OrderSnapshot.aio_get(OrderSnapshot.id == stale.id)
            fresh_status = await OrderSnapshot.aio_get(OrderSnapshot.id == fresh.id)
            ready_status = await OrderSnapshot.aio_get(OrderSnapshot.id == ready.id)
            assert stale_status.status == "EXPIRED"
            assert fresh_status.status == "RECEIVING"
            assert ready_status.status == "READY"
        finally:
            await _cleanup(token)
            await close_database()

    _run(scenario)
