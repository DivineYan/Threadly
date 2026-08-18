"""Produce one deterministic order snapshot and measure time until it is ready."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaProducer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import OrderSnapshot
from src.ingestion.contracts import OrderLine, snapshot_checksum


def _percentile(values: list[float], percentile: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentile / 100
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _events(run_id: str, rows: int, occurred_at: str) -> list[dict[str, Any]]:
    platform = "benchmark"
    shop_id = f"kafka-bench-{run_id}"
    batch_id = f"kafka-bench-{run_id}"
    prefix = f"kafka-bench:{run_id}"
    lines = [
        OrderLine(
            event_id=f"{prefix}:line:{line_no}",
            event_type="ORDER_LINE",
            platform=platform,
            shop_id=shop_id,
            batch_id=batch_id,
            occurred_at=occurred_at,
            line_no=line_no,
            order_id=f"order-{run_id}-{line_no:05d}",
            payload={"sku": f"BENCH-{line_no:05d}", "quantity": 1},
        )
        for line_no in range(1, rows + 1)
    ]
    started = {
        "event_id": f"{prefix}:started",
        "event_type": "BATCH_STARTED",
        "platform": platform,
        "shop_id": shop_id,
        "batch_id": batch_id,
        "occurred_at": occurred_at,
        "expected_count": rows,
    }
    completed = {
        "event_id": f"{prefix}:completed",
        "event_type": "BATCH_COMPLETED",
        "platform": platform,
        "shop_id": shop_id,
        "batch_id": batch_id,
        "occurred_at": occurred_at,
        "expected_count": rows,
        "checksum_algorithm": "sha256",
        "checksum": snapshot_checksum(lines),
    }
    return [started, *(line.model_dump(mode="json") for line in lines), completed]


async def _wait_for_terminal_snapshot(
    *, platform: str, shop_id: str, batch_id: str, timeout_seconds: float
) -> OrderSnapshot:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        snapshot = await OrderSnapshot.aio_get_or_none(
            (OrderSnapshot.platform == platform)
            & (OrderSnapshot.shop_id == shop_id)
            & (OrderSnapshot.batch_id == batch_id)
        )
        if snapshot is not None and snapshot.status in {"READY", "TRIGGERED", "INVALID", "EXPIRED"}:
            return snapshot
        await asyncio.sleep(0.1)
    raise TimeoutError(f"snapshot {batch_id} was not ready within {timeout_seconds} seconds")


async def benchmark(*, run_id: str, rows: int, timeout_seconds: float) -> dict[str, Any]:
    settings = get_settings()
    occurred_at = "2026-01-01T00:00:00+00:00"
    events = _events(run_id, rows, occurred_at)
    platform = "benchmark"
    shop_id = f"kafka-bench-{run_id}"
    batch_id = f"kafka-bench-{run_id}"
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka.bootstrap_servers,
        acks="all",
    )
    init_database(settings, databases=("ops",))
    started_at = time.perf_counter()
    try:
        await producer.start()
        for event in events[:-1]:
            await producer.send_and_wait(
                settings.kafka.topic,
                json.dumps(event, separators=(",", ":")).encode("utf-8"),
                key=batch_id.encode("utf-8"),
            )
        completion_sent_at = time.perf_counter()
        await producer.send_and_wait(
            settings.kafka.topic,
            json.dumps(events[-1], separators=(",", ":")).encode("utf-8"),
            key=batch_id.encode("utf-8"),
        )
        snapshot = await _wait_for_terminal_snapshot(
            platform=platform,
            shop_id=shop_id,
            batch_id=batch_id,
            timeout_seconds=timeout_seconds,
        )
        elapsed_seconds = time.perf_counter() - started_at
        ready_latency_ms = (time.perf_counter() - completion_sent_at) * 1000
        invalid_count = int(snapshot.status == "INVALID")
        event_ids = [str(event["event_id"]) for event in events]
        duplicate_count = len(event_ids) - len(set(event_ids))
        report = {
            "run_id": run_id,
            "rows": rows,
            "elapsed_seconds": round(elapsed_seconds, 4),
            "rows_per_second": round(rows / elapsed_seconds, 2),
            "ready_latency_p50_ms": round(_percentile([ready_latency_ms], 50), 2),
            "ready_latency_p95_ms": round(_percentile([ready_latency_ms], 95), 2),
            "ready_latency_p99_ms": round(_percentile([ready_latency_ms], 99), 2),
            "duplicate_count": duplicate_count,
            "invalid_count": invalid_count,
            "snapshot_status": snapshot.status,
        }
        if snapshot.status not in {"READY", "TRIGGERED"}:
            raise RuntimeError(f"benchmark snapshot finished as {snapshot.status}: {report}")
        return report
    finally:
        await producer.stop()
        await close_database()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True, help="stable identifier that makes the event stream reproducible")
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--timeout-seconds", type=float, default=120)
    parser.add_argument("--output", type=Path, help="optional JSON evidence file path")
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")
    if args.timeout_seconds <= 0:
        parser.error("--timeout-seconds must be positive")

    if sys.platform == "win32":
        loop = asyncio.SelectorEventLoop()
        try:
            report = loop.run_until_complete(
                benchmark(run_id=args.run_id, rows=args.rows, timeout_seconds=args.timeout_seconds)
            )
        finally:
            loop.close()
    else:
        report = asyncio.run(
            benchmark(run_id=args.run_id, rows=args.rows, timeout_seconds=args.timeout_seconds)
        )
    output = json.dumps(report, ensure_ascii=False, indent=2)
    print(output)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
