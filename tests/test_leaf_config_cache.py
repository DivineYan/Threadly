import asyncio
import gc
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from src.leaf.client import LeafCallError
from src.leaf.config_cache import LeafConfigCache


def test_leaf_static_config_is_cached_for_five_seconds_but_control_is_live():
    async def scenario():
        now = [0.0]
        static_loads = 0
        control_loads = 0
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_static(code):
            nonlocal static_loads
            static_loads += 1
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config={"api_key_env": "LEAF_KEY"},
                timeout_ms=1200,
                retry=1,
                fallback_leaf_code=None,
                meta={"region": "US"},
                updated_at=updated_at,
            )

        async def load_control(code):
            nonlocal control_loads
            control_loads += 1
            return True, updated_at

        cache = LeafConfigCache(
            ttl_seconds=5.0,
            clock=lambda: now[0],
            static_loader=load_static,
            control_loader=load_control,
        )
        first = await cache.get("logistics_api")
        first.meta["region"] = "mutated"
        second = await cache.get("logistics_api")

        assert static_loads == 1
        assert control_loads == 2
        assert second.meta == {"region": "US"}

        now[0] = 5.01
        await cache.get("logistics_api")
        assert static_loads == 2
        assert control_loads == 3

    asyncio.run(scenario())


def test_leaf_config_cache_coalesces_concurrent_static_cold_loads():
    async def scenario():
        control_loads = 0
        static_loads = 0
        all_controls_seen = asyncio.Event()
        release_static = asyncio.Event()
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_control(code):
            nonlocal control_loads
            control_loads += 1
            if control_loads == 5:
                all_controls_seen.set()
            return True, updated_at

        async def load_static(code):
            nonlocal static_loads
            static_loads += 1
            await release_static.wait()
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        requests = [
            asyncio.create_task(cache.get("logistics_api"))
            for _ in range(5)
        ]
        await asyncio.wait_for(all_controls_seen.wait(), timeout=1)

        assert control_loads == 5
        assert static_loads == 1

        release_static.set()
        assert all(await asyncio.gather(*requests))

    asyncio.run(scenario())


def test_leaf_config_cache_cleans_failed_inflight_load_before_retrying():
    async def scenario():
        static_loads = 0
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_control(code):
            return True, updated_at

        async def load_static(code):
            nonlocal static_loads
            static_loads += 1
            if static_loads == 1:
                raise OSError("database unavailable")
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        with pytest.raises(LeafCallError, match="静态配置读取失败"):
            await cache.get("logistics_api")
        assert cache._inflight == {}

        assert await cache.get("logistics_api") is not None
        assert static_loads == 2

    asyncio.run(scenario())


def test_cancelling_one_waiter_keeps_shared_static_load_for_other_waiters():
    async def scenario():
        static_started = asyncio.Event()
        release_static = asyncio.Event()
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_control(code):
            return True, updated_at

        async def load_static(code):
            static_started.set()
            await release_static.wait()
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        cancelled_waiter = asyncio.create_task(cache.get("logistics_api"))
        await asyncio.wait_for(static_started.wait(), timeout=1)
        surviving_waiter = asyncio.create_task(cache.get("logistics_api"))
        await asyncio.sleep(0)

        cancelled_waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled_waiter
        assert "logistics_api" in cache._inflight

        release_static.set()
        assert await surviving_waiter is not None
        assert cache._inflight == {}

    asyncio.run(scenario())


def test_cancelled_last_waiter_does_not_leave_completed_static_load_inflight():
    async def scenario():
        static_started = asyncio.Event()
        release_static = asyncio.Event()
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_control(code):
            return True, updated_at

        async def load_static(code):
            static_started.set()
            await release_static.wait()
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        waiter = asyncio.create_task(cache.get("logistics_api"))
        await asyncio.wait_for(static_started.wait(), timeout=1)

        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        release_static.set()
        await asyncio.sleep(0)

        assert cache._inflight == {}

    asyncio.run(scenario())


def test_cancelled_last_waiter_retrieves_later_static_loader_error():
    async def scenario():
        static_started = asyncio.Event()
        release_static = asyncio.Event()
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_control(code):
            return True, updated_at

        async def load_static(code):
            static_started.set()
            await release_static.wait()
            raise OSError("database unavailable")

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        waiter = asyncio.create_task(cache.get("logistics_api"))
        await asyncio.wait_for(static_started.wait(), timeout=1)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        release_static.set()
        await asyncio.sleep(0)
        assert cache._inflight == {}

    reports = []
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.set_exception_handler(lambda _loop, context: reports.append(context))
    try:
        loop.run_until_complete(scenario())
        gc.collect()
        loop.run_until_complete(asyncio.sleep(0))
        assert reports == []
    finally:
        loop.close()
        asyncio.set_event_loop(None)


def test_leaf_disable_is_observed_before_cached_static_config_expires():
    async def scenario():
        enabled = [True]
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_static(code):
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        async def load_control(code):
            return enabled[0], updated_at

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        assert await cache.get("logistics_api") is not None

        enabled[0] = False
        assert await cache.get("logistics_api") is None

    asyncio.run(scenario())


def test_leaf_static_config_refreshes_when_live_control_version_changes():
    async def scenario():
        static_loads = 0
        updated_at = [datetime(2026, 8, 16, tzinfo=timezone.utc)]

        async def load_static(code):
            nonlocal static_loads
            static_loads += 1
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url=f"https://leaf-{static_loads}.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at[0],
            )

        async def load_control(code):
            return True, updated_at[0]

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        first = await cache.get("logistics_api")
        updated_at[0] = datetime(2026, 8, 16, 0, 0, 1, tzinfo=timezone.utc)
        second = await cache.get("logistics_api")

        assert static_loads == 2
        assert first.base_url == "https://leaf-1.example"
        assert second.base_url == "https://leaf-2.example"

    asyncio.run(scenario())


def test_leaf_control_query_failure_does_not_use_cached_config():
    async def scenario():
        fail_control = [False]
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_static(code):
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        async def load_control(code):
            if fail_control[0]:
                raise OSError("database unavailable")
            return True, updated_at

        cache = LeafConfigCache(
            static_loader=load_static,
            control_loader=load_control,
        )
        assert await cache.get("logistics_api") is not None

        fail_control[0] = True
        with pytest.raises(LeafCallError, match="控制配置读取失败"):
            await cache.get("logistics_api")

    asyncio.run(scenario())


def test_leaf_static_refresh_failure_fails_after_cache_expiry():
    async def scenario():
        now = [0.0]
        fail_static = [False]
        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)

        async def load_static(code):
            if fail_static[0]:
                raise OSError("database unavailable")
            return SimpleNamespace(
                code=code,
                kind="logistics",
                base_url="https://leaf.example",
                auth_config=None,
                timeout_ms=1200,
                retry=0,
                fallback_leaf_code=None,
                meta=None,
                updated_at=updated_at,
            )

        async def load_control(code):
            return True, updated_at

        cache = LeafConfigCache(
            clock=lambda: now[0],
            static_loader=load_static,
            control_loader=load_control,
        )
        assert await cache.get("logistics_api") is not None

        now[0] = 5.01
        fail_static[0] = True
        with pytest.raises(LeafCallError, match="静态配置读取失败"):
            await cache.get("logistics_api")

    asyncio.run(scenario())


def test_healthy_leaf_call_uses_static_config_without_breaker_write(monkeypatch):
    async def scenario():
        from src.leaf import client as client_module

        updated_at = datetime(2026, 8, 16, tzinfo=timezone.utc)
        config = SimpleNamespace(
            code="logistics_api",
            kind="logistics",
            base_url="http://localhost:9",
            auth_config=None,
            timeout_ms=1200,
            retry=0,
            fallback_leaf_code=None,
            meta=None,
            updated_at=updated_at,
        )

        async def get_config(code):
            assert code == "logistics_api"
            return config

        async def unexpected_persist(*_args):
            raise AssertionError("healthy closed breaker must not write a snapshot")

        monkeypatch.setattr(client_module.leaf_config_cache, "get", get_config)
        monkeypatch.setattr(client_module, "_persist_breaker", unexpected_persist)
        monkeypatch.setenv("LEAF_MOCK", "true")
        client_module._breakers._map.clear()
        client = client_module.LeafClient()
        try:
            result = await client.call("logistics_api", "create_waybill")
        finally:
            await client.close()

        assert result["waybill_no"].startswith("MOCK_WB_")

    asyncio.run(scenario())
