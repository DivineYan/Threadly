import asyncio
from types import SimpleNamespace

from src.engine.template_cache import TemplateCache


def test_template_cache_reuses_for_five_seconds_and_returns_copies():
    async def scenario():
        now = [0.0]
        loads = 0

        async def load(code):
            nonlocal loads
            loads += 1
            return SimpleNamespace(
                code=code,
                version=3,
                business="fulfillment",
                nodes=[{"node_id": "sync"}],
                edges=[],
            )

        cache = TemplateCache(ttl_seconds=5.0, clock=lambda: now[0], loader=load)
        first = await cache.get_active("fulfillment_v1")
        first.nodes.append({"node_id": "mutated"})
        second = await cache.get_active("fulfillment_v1")

        assert loads == 1
        assert second.nodes == [{"node_id": "sync"}]

        now[0] = 5.01
        await cache.get_active("fulfillment_v1")
        assert loads == 2

    asyncio.run(scenario())


def test_legacy_lookup_rejects_different_version():
    async def scenario():
        async def load(code):
            return SimpleNamespace(
                code=code,
                version=4,
                business="fulfillment",
                nodes=[],
                edges=[],
            )

        cache = TemplateCache(loader=load)

        assert await cache.get_legacy("fulfillment_v1", 3) is None

    asyncio.run(scenario())


def test_legacy_lookup_refreshes_when_a_different_version_is_requested():
    async def scenario():
        loads = 0

        async def load(code):
            nonlocal loads
            loads += 1
            return SimpleNamespace(
                code=code,
                version=loads,
                business="fulfillment",
                nodes=[],
                edges=[],
            )

        cache = TemplateCache(loader=load)

        assert (await cache.get_legacy("fulfillment_v1", 1)).version == 1
        assert (await cache.get_legacy("fulfillment_v1", 2)).version == 2
        assert loads == 2

    asyncio.run(scenario())


def test_template_cache_coalesces_concurrent_cold_loads():
    async def scenario():
        loads = 0
        started = asyncio.Event()
        release = asyncio.Event()

        async def load(code):
            nonlocal loads
            loads += 1
            started.set()
            await release.wait()
            return SimpleNamespace(
                code=code,
                version=1,
                business="fulfillment",
                nodes=[],
                edges=[],
            )

        cache = TemplateCache(loader=load)
        tasks = [asyncio.create_task(cache.get_active("fulfillment_v1")) for _ in range(5)]
        await asyncio.wait_for(started.wait(), timeout=1)
        assert loads == 1

        release.set()
        snapshots = await asyncio.gather(*tasks)
        assert [snapshot.version for snapshot in snapshots] == [1] * 5

    asyncio.run(scenario())
