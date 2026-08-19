"""Validated Kafka order-ingestion event contracts."""

from datetime import datetime
from hashlib import sha256
import json
from typing import Annotated, Iterable, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, TypeAdapter


class _Event(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: StrictStr
    platform: StrictStr
    shop_id: StrictStr
    batch_id: StrictStr
    occurred_at: datetime


class BatchStarted(_Event):
    event_type: Literal["BATCH_STARTED"]
    expected_count: StrictInt = Field(gt=0)


class OrderLine(_Event):
    event_type: Literal["ORDER_LINE"]
    line_no: StrictInt = Field(gt=0)
    order_id: StrictStr
    payload: dict


class BatchCompleted(_Event):
    event_type: Literal["BATCH_COMPLETED"]
    expected_count: StrictInt = Field(gt=0)
    checksum_algorithm: Literal["sha256"]
    checksum: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")


Event = Annotated[BatchStarted | OrderLine | BatchCompleted, Field(discriminator="event_type")]
_event_adapter = TypeAdapter(Event)


def parse_event(value: dict) -> BatchStarted | OrderLine | BatchCompleted:
    """Parse a strict, discriminated order-ingestion event."""
    return _event_adapter.validate_python(value)


def snapshot_checksum(lines: Iterable[OrderLine]) -> str:
    """Return the canonical SHA-256 checksum for unique, ordered order lines."""
    ordered_lines = sorted(lines, key=lambda line: line.line_no)
    if len({line.line_no for line in ordered_lines}) != len(ordered_lines):
        raise ValueError("duplicate line_no in snapshot")
    if len({(line.platform, line.shop_id) for line in ordered_lines}) > 1:
        raise ValueError("mixed platform/shop scope in snapshot")

    digest = sha256()
    for line in ordered_lines:
        row = {"line_no": line.line_no, "order_id": line.order_id, "payload": line.payload}
        digest.update(
            json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
        )
    return digest.hexdigest()
