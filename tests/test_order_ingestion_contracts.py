from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from src.ingestion.contracts import (
    BatchCompleted,
    BatchStarted,
    OrderLine,
    parse_event,
    snapshot_checksum,
)


def test_parse_event_returns_the_matching_event_model():
    started = parse_event(
        {
            "event_id": "started-1",
            "event_type": "BATCH_STARTED",
            "platform": "shopify",
            "shop_id": "shop-1",
            "batch_id": "batch-1",
            "occurred_at": "2026-08-18T08:00:00Z",
            "expected_count": 2,
        }
    )
    line = parse_event(
        {
            "event_id": "line-1",
            "event_type": "ORDER_LINE",
            "platform": "shopify",
            "shop_id": "shop-1",
            "batch_id": "batch-1",
            "occurred_at": "2026-08-18T08:01:00Z",
            "line_no": 1,
            "order_id": "order-1",
            "payload": {"sku": "sku-1"},
        }
    )
    completed = parse_event(
        {
            "event_id": "completed-1",
            "event_type": "BATCH_COMPLETED",
            "platform": "shopify",
            "shop_id": "shop-1",
            "batch_id": "batch-1",
            "occurred_at": "2026-08-18T08:02:00Z",
            "expected_count": 2,
            "checksum_algorithm": "sha256",
            "checksum": "a" * 64,
        }
    )

    assert isinstance(started, BatchStarted)
    assert isinstance(line, OrderLine)
    assert isinstance(completed, BatchCompleted)
    assert line.occurred_at == datetime(2026, 8, 18, 8, 1, tzinfo=timezone.utc)


def test_parse_event_requires_event_id():
    with pytest.raises(ValidationError, match="event_id"):
        parse_event(
            {
                "event_type": "BATCH_STARTED",
                "platform": "shopify",
                "shop_id": "shop-1",
                "batch_id": "batch-1",
                "occurred_at": "2026-08-18T08:00:00Z",
                "expected_count": 1,
            }
        )


def test_parse_event_rejects_non_positive_line_no():
    with pytest.raises(ValidationError, match="line_no"):
        parse_event(
            {
                "event_id": "line-1",
                "event_type": "ORDER_LINE",
                "platform": "shopify",
                "shop_id": "shop-1",
                "batch_id": "batch-1",
                "occurred_at": "2026-08-18T08:01:00Z",
                "line_no": 0,
                "order_id": "order-1",
                "payload": {},
            }
        )


def test_snapshot_checksum_is_invariant_to_payload_key_order():
    first = OrderLine(
        event_id="line-2",
        event_type="ORDER_LINE",
        platform="shopify",
        shop_id="shop-1",
        batch_id="batch-1",
        occurred_at="2026-08-18T08:01:00Z",
        line_no=2,
        order_id="order-2",
        payload={"color": "red", "size": "M"},
    )
    second = OrderLine(
        event_id="line-1",
        event_type="ORDER_LINE",
        platform="shopify",
        shop_id="shop-1",
        batch_id="batch-1",
        occurred_at="2026-08-18T08:01:00Z",
        line_no=1,
        order_id="order-1",
        payload={"items": [{"sku": "sku-1", "qty": 1}]},
    )
    reordered_first = first.model_copy(update={"payload": {"size": "M", "color": "red"}})

    assert (
        snapshot_checksum([first, second])
        == "0867e773580538372523b39be213ac468f106599d25e19bafbf406530cecec2b"
    )
    assert snapshot_checksum([first, second]) == snapshot_checksum([second, reordered_first])


def test_snapshot_checksum_rejects_duplicate_line_numbers():
    line = OrderLine(
        event_id="line-1",
        event_type="ORDER_LINE",
        platform="shopify",
        shop_id="shop-1",
        batch_id="batch-1",
        occurred_at="2026-08-18T08:01:00Z",
        line_no=1,
        order_id="order-1",
        payload={},
    )

    with pytest.raises(ValueError, match="duplicate line_no"):
        snapshot_checksum([line, line.model_copy(update={"event_id": "line-2"})])


@pytest.mark.parametrize("scope_update", [{"platform": "amazon"}, {"shop_id": "shop-2"}])
def test_snapshot_checksum_rejects_mixed_platform_or_shop_scope(scope_update):
    line = OrderLine(
        event_id="line-1",
        event_type="ORDER_LINE",
        platform="shopify",
        shop_id="shop-1",
        batch_id="batch-1",
        occurred_at="2026-08-18T08:01:00Z",
        line_no=1,
        order_id="order-1",
        payload={},
    )

    with pytest.raises(ValueError, match="mixed platform/shop scope"):
        snapshot_checksum(
            [
                line,
                line.model_copy(update={"event_id": "line-2", "line_no": 2, **scope_update}),
            ]
        )
