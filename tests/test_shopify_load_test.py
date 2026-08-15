import pytest

from scripts.shopify_load_test import build_events, duplicate_job_count, summarize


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
        end_to_end_latencies_ms=[100, 200, 300],
        completion_seconds=5.0,
    )

    assert report["webhook"]["requests_per_second"] == 6.0
    assert report["orders"]["completed_per_second"] == 1.8
    assert report["correctness"]["duplicate_jobs"] == 0
    assert report["latency_ms"]["webhook_p95"] == 40
    assert report["latency_ms"]["end_to_end_p95"] == 300


def test_duplicate_job_count_uses_event_to_job_mapping() -> None:
    assert duplicate_job_count(
        [("event-1", "job-1"), ("event-1", "job-2"), ("event-2", "job-3")]
    ) == 1


def test_build_events_rejects_invalid_rate() -> None:
    with pytest.raises(ValueError, match="between 0 and 1"):
        build_events(order_count=10, duplicate_rate=1.1)
