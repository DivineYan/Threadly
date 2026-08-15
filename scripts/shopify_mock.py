"""可控的 Shopify 外部接口模拟器。

用法: python scripts/shopify_mock.py --latency-ms 200 --failure-rate 0.01 --rate-limit 100
"""
from __future__ import annotations

import argparse
import asyncio
import random
import time
from collections import defaultdict
from typing import Any

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Response


def create_app(
    *, latency_ms: int = 200, failure_rate: float = 0.0, rate_limit_per_second: int = 100
) -> FastAPI:
    if latency_ms < 0:
        raise ValueError("latency_ms must be non-negative")
    if not 0 <= failure_rate <= 1:
        raise ValueError("failure_rate must be between 0 and 1")
    if rate_limit_per_second < 1:
        raise ValueError("rate_limit_per_second must be positive")
    app = FastAPI(title="Shopify API Mock")
    results: dict[str, dict[str, Any]] = {}
    key_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
    requests_per_window: defaultdict[int, int] = defaultdict(int)
    rng = random.Random(42)

    async def execute(
        action: str,
        payload: dict[str, Any],
        response: Response,
        idempotency_key: str | None,
    ) -> dict[str, Any]:
        window = int(time.monotonic())
        requests_per_window[window] += 1
        if requests_per_window[window] > rate_limit_per_second:
            raise HTTPException(status_code=429, detail="mock Shopify rate limit")

        lock = key_locks[idempotency_key] if idempotency_key else asyncio.Lock()
        async with lock:
            if idempotency_key and idempotency_key in results:
                response.headers["X-Mock-Idempotent-Replay"] = "true"
                return results[idempotency_key]

            await asyncio.sleep(latency_ms / 1000)
            if rng.random() < failure_rate:
                raise HTTPException(status_code=503, detail="mock Shopify transient failure")

            result = {
                "ok": True,
                "action": action,
                "order_id": payload.get("order_id") or payload.get("id"),
            }
            if idempotency_key:
                results[idempotency_key] = result
            return result

    @app.post("/{action}")
    async def shopify_action(
        action: str,
        payload: dict[str, Any],
        response: Response,
        x_idempotency_key: str | None = Header(default=None),
    ) -> dict[str, Any]:
        return await execute(action, payload, response, x_idempotency_key)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a controllable Shopify API mock")
    parser.add_argument("--port", type=int, default=8101)
    parser.add_argument("--latency-ms", type=int, default=200)
    parser.add_argument("--failure-rate", type=float, default=0.0)
    parser.add_argument("--rate-limit", type=int, default=100)
    args = parser.parse_args()
    app = create_app(
        latency_ms=args.latency_ms,
        failure_rate=args.failure_rate,
        rate_limit_per_second=args.rate_limit,
    )
    uvicorn.run(app, host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
