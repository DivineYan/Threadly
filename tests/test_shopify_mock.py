import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from scripts.shopify_mock import create_app


def test_mock_reuses_result_for_same_idempotency_key() -> None:
    asyncio.run(_assert_mock_reuses_result())


async def _assert_mock_reuses_result() -> None:
    app = create_app(latency_ms=0, failure_rate=0, rate_limit_per_second=100)
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://shopify") as client:
        first = await client.post(
            "/update_tracking", json={"order_id": "o-1"}, headers={"X-Idempotency-Key": "k-1"}
        )
        second = await client.post(
            "/update_tracking", json={"order_id": "o-1"}, headers={"X-Idempotency-Key": "k-1"}
        )

    assert first.status_code == 200
    assert second.json() == first.json()
    assert second.headers["X-Mock-Idempotent-Replay"] == "true"


def test_mock_serializes_concurrent_idempotent_calls() -> None:
    asyncio.run(_assert_mock_serializes_concurrent_calls())


async def _assert_mock_serializes_concurrent_calls() -> None:
    app = create_app(latency_ms=20, failure_rate=0, rate_limit_per_second=100)
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://shopify") as client:
        first, second = await asyncio.gather(
            client.post("/update_tracking", json={"order_id": "o-1"}, headers={"X-Idempotency-Key": "k-1"}),
            client.post("/update_tracking", json={"order_id": "o-1"}, headers={"X-Idempotency-Key": "k-1"}),
        )

    replay_headers = [first.headers.get("X-Mock-Idempotent-Replay"), second.headers.get("X-Mock-Idempotent-Replay")]
    assert replay_headers.count("true") == 1


def test_mock_rejects_invalid_configuration() -> None:
    with pytest.raises(ValueError, match="latency_ms"):
        create_app(latency_ms=-1)


def test_mock_applies_rate_limit() -> None:
    asyncio.run(_assert_mock_applies_rate_limit())


async def _assert_mock_applies_rate_limit() -> None:
    app = create_app(latency_ms=0, failure_rate=0, rate_limit_per_second=1)
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://shopify") as client:
        first = await client.post("/get_order", json={"order_id": "o-1"})
        second = await client.post("/get_order", json={"order_id": "o-2"})

    assert first.status_code == 200
    assert second.status_code == 429
