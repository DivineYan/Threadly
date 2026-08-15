"""模拟 Shopify Webhook，分别测量入口和端到端订单吞吐。

前提: Cogniflow API、worker 已启动，并存在指向 fulfillment_v1 的 trigger。
用法: python scripts/shopify_load_test.py --trigger shopify_order --orders 1000 --concurrency 50
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime
import json
import math
import random
import time
import uuid
from typing import Any


TERMINAL_STATES = {"succeeded", "failed", "cancelled", "blocked"}


def build_events(
    order_count: int, duplicate_rate: float, seed: int | str = 42
) -> list[dict[str, Any]]:
    if order_count < 1:
        raise ValueError("order_count must be positive")
    if not 0 <= duplicate_rate <= 1:
        raise ValueError("duplicate_rate must be between 0 and 1")
    events = [
        {
            "event_id": f"shopify-load-{seed}-{i}",
            "id": f"order-{seed}-{i}",
            "order_id": f"order-{seed}-{i}",
            "items": [{"sku": f"SKU-{i % 100}", "qty": 1}],
            "country": "US",
        }
        for i in range(order_count)
    ]
    duplicate_count = round(order_count * duplicate_rate)
    deliveries = events + [dict(events[i]) for i in range(duplicate_count)]
    random.Random(seed).shuffle(deliveries)
    return deliveries


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(percentile * len(ordered)) - 1)
    return round(ordered[index], 2)


def duplicate_job_count(event_job_pairs: list[tuple[str, str]]) -> int:
    jobs_by_event: dict[str, set[str]] = {}
    for event_id, job_id in event_job_pairs:
        jobs_by_event.setdefault(event_id, set()).add(job_id)
    return sum(max(0, len(job_ids) - 1) for job_ids in jobs_by_event.values())


def job_latency_ms(job: dict[str, Any]) -> dict[str, float] | None:
    timestamps = [job.get(name) for name in ("created_at", "started_at", "finished_at")]
    if not all(timestamps):
        return None
    created_at, started_at, finished_at = (
        datetime.fromisoformat(value) for value in timestamps
    )
    return {
        "queue": (started_at - created_at).total_seconds() * 1000,
        "execution": (finished_at - started_at).total_seconds() * 1000,
        "end_to_end": (finished_at - created_at).total_seconds() * 1000,
    }


def service_window_seconds(jobs: list[dict[str, Any]]) -> float:
    created = [datetime.fromisoformat(job["created_at"]) for job in jobs if job.get("created_at")]
    finished = [datetime.fromisoformat(job["finished_at"]) for job in jobs if job.get("finished_at")]
    if not created or not finished:
        return 0.0
    return (max(finished) - min(created)).total_seconds()


def summarize(
    *,
    total_requests: int,
    unique_orders: int,
    accepted: int,
    idempotent_hits: int,
    duplicate_jobs: int,
    request_latencies_ms: list[float],
    ingress_seconds: float,
    completed: int,
    failed: int,
    queue_latencies_ms: list[float],
    execution_latencies_ms: list[float],
    end_to_end_latencies_ms: list[float],
    completion_seconds: float,
) -> dict[str, Any]:
    return {
        "webhook": {
            "requests": total_requests,
            "accepted": accepted,
            "requests_per_second": round(accepted / ingress_seconds, 2) if ingress_seconds else 0,
        },
        "orders": {
            "unique": unique_orders,
            "completed": completed,
            "failed": failed,
            "completed_per_second": round(completed / completion_seconds, 2)
            if completion_seconds
            else 0,
        },
        "correctness": {
            "idempotent_hits": idempotent_hits,
            "duplicate_jobs": duplicate_jobs,
        },
        "latency_ms": {
            "webhook_p50": _percentile(request_latencies_ms, 0.50),
            "webhook_p95": _percentile(request_latencies_ms, 0.95),
            "webhook_p99": _percentile(request_latencies_ms, 0.99),
            "queue_p50": _percentile(queue_latencies_ms, 0.50),
            "queue_p95": _percentile(queue_latencies_ms, 0.95),
            "queue_p99": _percentile(queue_latencies_ms, 0.99),
            "execution_p50": _percentile(execution_latencies_ms, 0.50),
            "execution_p95": _percentile(execution_latencies_ms, 0.95),
            "execution_p99": _percentile(execution_latencies_ms, 0.99),
            "end_to_end_p50": _percentile(end_to_end_latencies_ms, 0.50),
            "end_to_end_p95": _percentile(end_to_end_latencies_ms, 0.95),
            "end_to_end_p99": _percentile(end_to_end_latencies_ms, 0.99),
        },
        "duration_seconds": {
            "ingress": round(ingress_seconds, 3),
            "completion": round(completion_seconds, 3),
        },
    }


async def run_load(
    *,
    api_url: str,
    trigger_code: str,
    order_count: int,
    concurrency: int,
    duplicate_rate: float,
    timeout_seconds: float,
) -> dict[str, Any]:
    import httpx

    if concurrency < 1:
        raise ValueError("concurrency must be positive")
    seed = uuid.uuid4().hex
    events = build_events(order_count, duplicate_rate, seed)
    semaphore = asyncio.Semaphore(concurrency)
    request_latencies: list[float] = []
    job_ids: set[str] = set()
    responses: list[dict[str, Any]] = []

    async with httpx.AsyncClient(base_url=api_url, timeout=30) as client:
        async def send(event: dict[str, Any]) -> None:
            async with semaphore:
                started = time.perf_counter()
                try:
                    response = await client.post(
                        f"/api/v1/trigger/webhook/{trigger_code}", json=event
                    )
                    request_latencies.append((time.perf_counter() - started) * 1000)
                    if response.is_success:
                        body = response.json()
                        body.update(accepted=True, event_id=event["event_id"])
                        job_id = body.get("job_id")
                        if job_id:
                            job_ids.add(job_id)
                        responses.append(body)
                    else:
                        responses.append({"accepted": False, "status": response.status_code})
                except httpx.HTTPError as exc:
                    responses.append({"accepted": False, "error": str(exc)})

        ingress_started = time.perf_counter()
        await asyncio.gather(*(send(event) for event in events))
        ingress_seconds = time.perf_counter() - ingress_started

        statuses: dict[str, str] = {}
        queue_latencies: list[float] = []
        execution_latencies: list[float] = []
        finished_latencies: list[float] = []
        terminal_jobs: list[dict[str, Any]] = []
        pending = set(job_ids)
        deadline = time.perf_counter() + timeout_seconds
        poll_semaphore = asyncio.Semaphore(min(concurrency, 100))

        async def poll(job_id: str) -> tuple[str, dict[str, Any] | None]:
            async with poll_semaphore:
                try:
                    response = await client.get(f"/api/v1/jobs/{job_id}")
                    return job_id, response.json()["job"] if response.is_success else None
                except httpx.HTTPError:
                    return job_id, None

        while pending and time.perf_counter() < deadline:
            snapshots = await asyncio.gather(*(poll(job_id) for job_id in pending))
            for job_id, job in snapshots:
                if job is None:
                    continue
                status = job["status"]
                if status in TERMINAL_STATES:
                    statuses[job_id] = status
                    pending.remove(job_id)
                    terminal_jobs.append(job)
                    latency = job_latency_ms(job)
                    if latency is not None:
                        queue_latencies.append(latency["queue"])
                        execution_latencies.append(latency["execution"])
                        finished_latencies.append(latency["end_to_end"])
            if pending:
                await asyncio.sleep(0.2)
        observation_seconds = time.perf_counter() - ingress_started
        completion_seconds = service_window_seconds(terminal_jobs)

    accepted = sum(bool(item.get("accepted")) for item in responses)
    idempotent_hits = sum(bool(item.get("idempotent_hit")) for item in responses)
    event_job_pairs = [
        (item["event_id"], item["job_id"])
        for item in responses
        if item.get("accepted") and item.get("event_id") and item.get("job_id")
    ]
    completed = sum(status == "succeeded" for status in statuses.values())
    failed = sum(status in {"failed", "cancelled", "blocked"} for status in statuses.values())
    report = summarize(
        total_requests=len(events),
        unique_orders=order_count,
        accepted=accepted,
        idempotent_hits=idempotent_hits,
        duplicate_jobs=duplicate_job_count(event_job_pairs),
        request_latencies_ms=request_latencies,
        ingress_seconds=ingress_seconds,
        completed=completed,
        failed=failed,
        queue_latencies_ms=queue_latencies,
        execution_latencies_ms=execution_latencies,
        end_to_end_latencies_ms=finished_latencies,
        completion_seconds=completion_seconds,
    )
    report["orders"]["timed_out"] = len(pending)
    report["duration_seconds"]["observation"] = round(observation_seconds, 3)
    error_counts: dict[str, int] = {}
    for item in responses:
        if item.get("accepted"):
            continue
        key = str(item.get("status") or item.get("error") or "unknown")
        error_counts[key] = error_counts.get(key, 0) + 1
    report["webhook"]["errors"] = error_counts
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Shopify webhook end-to-end load test")
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--trigger", default="shopify_order")
    parser.add_argument("--orders", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--duplicate-rate", type=float, default=0.1)
    parser.add_argument("--timeout", type=float, default=300)
    args = parser.parse_args()
    report = asyncio.run(
        run_load(
            api_url=args.api,
            trigger_code=args.trigger,
            order_count=args.orders,
            concurrency=args.concurrency,
            duplicate_rate=args.duplicate_rate,
            timeout_seconds=args.timeout,
        )
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
