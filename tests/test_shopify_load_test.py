import pytest

from scripts.shopify_load_test import (
    build_events,
    duplicate_job_count,
    job_latency_ms,
    service_window_seconds,
    summarize,
)


def test_build_events_adds_exact_duplicate_deliveries() -> None:
    events = build_events(order_count=4, duplicate_rate=0.5, seed=7)

    assert len(events) == 6
    assert len({event["event_id"] for event in events}) == 4


def test_summarize_separates_webhook_and_order_throughput() -> None:
    report = summarize(
        total_requests=12,
        unique_orders=10,
        accepted=12,
        idempotent_hits=2,
        duplicate_jobs=0,
        request_latencies_ms=[10, 20, 30, 40],
        ingress_seconds=2.0,
        completed=9,
        failed=1,
        queue_latencies_ms=[20, 40, 60],
        execution_latencies_ms=[80, 160, 240],
        end_to_end_latencies_ms=[100, 200, 300],
        completion_seconds=5.0,
    )

    assert report["webhook"]["requests_per_second"] == 6.0
    assert report["orders"]["completed_per_second"] == 1.8
    assert report["correctness"]["duplicate_jobs"] == 0
    assert report["latency_ms"]["webhook_p95"] == 40
    assert report["latency_ms"]["queue_p95"] == 60
    assert report["latency_ms"]["execution_p95"] == 240
    assert report["latency_ms"]["end_to_end_p95"] == 300


def test_duplicate_job_count_uses_event_to_job_mapping() -> None:
    assert duplicate_job_count(
        [("event-1", "job-1"), ("event-1", "job-2"), ("event-2", "job-3")]
    ) == 1


def test_job_latency_uses_server_lifecycle_timestamps() -> None:
    latency = job_latency_ms(
        {
            "created_at": "2026-08-16T00:00:00+00:00",
            "started_at": "2026-08-16T00:00:00.250000+00:00",
            "finished_at": "2026-08-16T00:00:01+00:00",
        }
    )

    assert latency == {
        "queue": 250.0,
        "execution": 750.0,
        "end_to_end": 1000.0,
    }


def test_service_window_uses_first_created_and_last_finished_job() -> None:
    seconds = service_window_seconds(
        [
            {
                "created_at": "2026-08-16T00:00:02+00:00",
                "finished_at": "2026-08-16T00:00:03+00:00",
            },
            {
                "created_at": "2026-08-16T00:00:00+00:00",
                "finished_at": "2026-08-16T00:00:05+00:00",
            },
        ]
    )

    assert seconds == 5.0


def test_build_events_rejects_invalid_rate() -> None:
    with pytest.raises(ValueError, match="between 0 and 1"):
        build_events(order_count=10, duplicate_rate=1.1)
