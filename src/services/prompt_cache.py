"""Prompt variant 候选集 L2 缓存(M6).

缓存"某 prompt_code 当前的可选 variant 集合"(full/canary/shadow), NOT 单 Job 路由结果.
路由结果与 job_id 有关 → 按 Job 缓存会产生大量低复用 key, 故 Worker 取候选后在本地分桶.

key:   prompt:{code}:variants  → {full?, canary?, shadow?}
TTL:   60s(prompt_variant_ttl_seconds)
失效:  运营 API(发布/回滚/比例/删除)写 PG 后 delete key + publish cfg:prompt:{code}
降级:  Redis 挂 → L2 miss → 直查 prompt_service 组装, 不回填
"""

from __future__ import annotations

import copy
from typing import Any, Optional

from loguru import logger as log

from src.engine.redis_client import redis_cache
from src.config import get_settings
from src.database.models import PromptVariant
from src.services import prompt_service as ps


_L2_TTL = 60  # 由 settings.redis.prompt_variant_ttl_seconds 提供; 此处的默认供测试


def _variant_to_dict(v: PromptVariant) -> dict[str, Any]:
    return {
        "variant_id": v.id,
        "version": v.version,
        "body": v.body,
        "rollout_status": v.rollout_status,
        "rollout_percent": v.rollout_percent,
    }


async def _load_candidates(prompt_code: str) -> Optional[dict[str, Any]]:
    """从 PG 组装候选集. prompt 不存在返回 None."""
    prompt = await ps.get_prompt(prompt_code)
    if prompt is None:
        return None
    full = await ps.get_full_variant(prompt.id)
    canary = await ps.get_canary_variant(prompt.id)
    # shadow: rollout_status=shadow(可能多条, 取首条; D 影子模式)
    shadow_rows = await (
        PromptVariant.select().where(
            (PromptVariant.prompt_id == prompt.id)
            & (PromptVariant.rollout_status == "shadow")
        ).aio_execute()
    )
    shadow = shadow_rows[0] if shadow_rows else None
    return {
        "prompt_id": prompt.id,
        "prompt_code": prompt.code,
        "current_variant_id": prompt.current_variant_id,
        "full": _variant_to_dict(full) if full else None,
        "canary": _variant_to_dict(canary) if canary else None,
        "shadow": _variant_to_dict(shadow) if shadow else None,
    }


async def get_variants_cached(prompt_code: str) -> Optional[dict[str, Any]]:
    """L2 → PG → 回填. 返回候选集 dict 或 None(prompt 不存在)."""
    key = f"prompt:{prompt_code}:variants"
    ttl = get_settings().redis.prompt_variant_ttl_seconds
    cached = await redis_cache.get_json(key)
    if cached is not None:
        return copy.deepcopy(cached)
    data = await _load_candidates(prompt_code)
    if data is not None:
        await redis_cache.set_json(key, data, ttl)
    return data


async def invalidate(prompt_code: str) -> None:
    """运营 API 写 PG 成功后调: 删 L2 + 广播(Worker 侧此刀无 L1, 广播占位)."""
    key = f"prompt:{prompt_code}:variants"
    await redis_cache.delete(key)
    await redis_cache.publish(f"cfg:prompt:{prompt_code}", prompt_code)


__all__ = ["get_variants_cached", "invalidate"]
