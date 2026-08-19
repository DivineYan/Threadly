"""M6 L2 缓存测试: L1→L2→PG 回填链 + 失效 + 降级.

风格沿用现有 template_cache 测试: 注入 fake loaders/L2, 不连真实 DB/Redis.
"""

import asyncio
from types import SimpleNamespace

from src.engine.template_cache import TemplateCache, TemplateSnapshot


class FakeL2:
    """最小 RedisCache 子集: get_json/set_json/delete/publish, 内存 dict.

    errors=True 时模拟 RedisCache 降级行为: 读返回 None(miss), 写/发布静默 False.
    (RedisCache 对外承诺永不抛——真实 Redis 挂由其内部 catch 转 miss.)

    真实 RedisCache 在 Redis 不可用时同样返回 miss/False, 故 errors 模拟的是
    "降级后的 RedisCache", 上层(prompt_cache等)只见 miss, 自动回源 PG."""

    def __init__(self, errors: bool = False):
        self._store: dict[str, str] = {}
        self.published: list[tuple[str, str]] = []
        self.errors = errors

    async def get_json(self, key):
        if self.errors:
            return None  # 降级: miss
        v = self._store.get(key)
        if v is None:
            return None
        import json
        return json.loads(v)

    async def set_json(self, key, value, ttl):
        if self.errors:
            return False
        import json
        self._store[key] = json.dumps(value)
        return True

    async def delete(self, key):
        if self.errors:
            return False
        self._store.pop(key, None)
        return True

    async def publish(self, channel, message):
        if self.errors:
            return False
        self.published.append((channel, message))
        return True


# ---- Template L2 ----

def _tpl(code, version, nodes=None):
    return SimpleNamespace(
        code=code, version=version, business="fulfillment",
        nodes=nodes or [{"node_id": "sync"}], edges=[],
    )


def test_template_active_l2_caches_and_avoids_pg():
    async def scenario():
        loads = 0
        l2 = FakeL2()

        async def load(code):
            nonlocal loads
            loads += 1
            return _tpl(code, 3)

        cache = TemplateCache(loader=load, l2=l2)
        await cache.get_active("f")  # PG
        await cache.get_active("f")  # L1
        assert loads == 1
        # 清 L1 模拟过期 → 应命中 L2, 不再查 PG
        cache._active_entries.clear()
        await cache.get_active("f")
        assert loads == 1, "L2 命中不应回源 PG"
        assert "workflow:active:f" in l2._store

    asyncio.run(scenario())


def test_template_legacy_l2_long_ttl_no_pg_reload():
    async def scenario():
        legacy_loads = 0
        l2 = FakeL2()

        async def legacy_load(code, version):
            nonlocal legacy_loads
            legacy_loads += 1
            return _tpl(code, version)

        cache = TemplateCache(legacy_loader=legacy_load, l2=l2)
        await cache.get_legacy("f", 5)   # PG + 回填 L2
        cache._legacy_entries.clear()    # L1 过期
        await cache.get_legacy("f", 5)   # L2 命中
        assert legacy_loads == 1
        # 不同 version 仍回源(各自的 key)
        await cache.get_legacy("f", 6)
        assert legacy_loads == 2

    asyncio.run(scenario())


def test_template_l2_degrades_to_pg_when_redis_down():
    async def scenario():
        loads = 0
        l2 = FakeL2(errors=True)  # Redis 挂

        async def load(code):
            nonlocal loads
            loads += 1
            return _tpl(code, 3)

        cache = TemplateCache(loader=load, l2=l2)
        snap = await cache.get_active("f")
        assert snap is not None and loads == 1
        cache._active_entries.clear()
        await cache.get_active("f")  # L2 失败 → 回源 PG
        assert loads == 2

    asyncio.run(scenario())


def test_template_invalidate_clears_l1_only():
    """invalidate 清 L1; L2 清理由发布端 delete 负责(invalidator 不删 L2)."""
    async def scenario():
        l2 = FakeL2()

        async def load(code):
            return _tpl(code, 3)

        async def legacy_load(code, version):
            return _tpl(code, version, nodes=[{"node_id": "v"}])

        cache = TemplateCache(loader=load, legacy_loader=legacy_load, l2=l2)
        await cache.get_active("f")
        await cache.get_legacy("f", 7)
        assert "f" in cache._active_entries
        assert ("f", 7) in cache._legacy_entries
        cache.invalidate("f")
        assert "f" not in cache._active_entries
        assert ("f", 7) not in cache._legacy_entries

    asyncio.run(scenario())


# ---- Prompt candidate cache(走 prompt_cache.get_variants_cached) ----

def test_prompt_cache_fills_l2_and_invalidates():
    async def scenario():
        import src.services.prompt_cache as pc

        l2 = FakeL2()
        original_redis = pc.redis_cache

        class _Settings:
            class redis:
                prompt_variant_ttl_seconds = 60

        # 替换依赖
        pc.redis_cache = l2

        async def fake_load(code):
            return {
                "prompt_id": "p1", "prompt_code": code, "current_variant_id": "v1",
                "full": {"variant_id": "v1", "version": 1, "body": "b",
                         "rollout_status": "full", "rollout_percent": 100},
                "canary": None, "shadow": None,
            }

        original_get_settings = pc.get_settings
        pc.get_settings = lambda: _Settings()
        pc._load_candidates = fake_load

        try:
            data1 = await pc.get_variants_cached("img")
            assert data1["full"]["variant_id"] == "v1"
            assert "prompt:img:variants" in l2._store
            await pc.invalidate("img")
            assert "prompt:img:variants" not in l2._store
            assert ("cfg:prompt:img", "img") in l2.published
        finally:
            pc.redis_cache = original_redis
            pc.get_settings = original_get_settings
            del pc._load_candidates

    asyncio.run(scenario())


def test_prompt_cache_degrades_when_redis_down():
    async def scenario():
        import src.services.prompt_cache as pc

        l2 = FakeL2(errors=True)
        pc.redis_cache = l2

        class _Settings:
            class redis:
                prompt_variant_ttl_seconds = 60

        original_get_settings = pc.get_settings
        pc.get_settings = lambda: _Settings()

        async def fake_load(code):
            return {"prompt_id": "p", "prompt_code": code, "current_variant_id": None,
                    "full": None, "canary": None, "shadow": None}

        pc._load_candidates = fake_load
        try:
            data = await pc.get_variants_cached("x")  # L2 抛错 → 回源, 不报错
            assert data is not None
        finally:
            pc.redis_cache = None
            pc.get_settings = original_get_settings
            del pc._load_candidates

    asyncio.run(scenario())


if __name__ == "__main__":
    for fn in [
        test_template_active_l2_caches_and_avoids_pg,
        test_template_legacy_l2_long_ttl_no_pg_reload,
        test_template_l2_degrades_to_pg_when_redis_down,
        test_template_invalidate_clears_l1_only,
        test_prompt_cache_fills_l2_and_invalidates,
        test_prompt_cache_degrades_when_redis_down,
    ]:
        fn()
        print("ok:", fn.__name__)
