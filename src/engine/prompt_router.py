"""PromptRouter: 灰度路由(F2.3, 新旧更替核心).

逻辑(决策②,Job创建时绑定 variant):
1. 查 prompt 的 canary variant + current(full) variant
2. 有 canary → 按 hash(job_id) % 100 < rollout_percent 选 canary, 否则 current
3. 无 canary → 直接 current
4. 无 current(首次配) → 返回 None(由调用方处理, M2 起步可要求先 rollout full)
稳定分桶: 同 job_id 永远命中同 variant(重放/重跑一致).

支持 image_positive + image_negative 成对(prompt.kind 区分), 路由正向后配对取负向同版本.
"""

from __future__ import annotations

import hashlib
from typing import Optional

from src.database.models import PromptVariant
from src.services import prompt_service as ps
from src.services import prompt_cache


def _bucket(job_id: str) -> int:
    """稳定分桶 0-99."""
    h = hashlib.sha256(job_id.encode()).hexdigest()
    return int(h[:8], 16) % 100


def _to_variant_dict(prompt_id: str, prompt_code: str, v: Optional[dict]) -> Optional[dict]:
    if v is None:
        return None
    return {
        "prompt_id": prompt_id,
        "prompt_code": prompt_code,
        "variant_id": v["variant_id"],
        "version": v["version"],
        "body": v["body"],
        "rollout_status": v["rollout_status"],
    }


async def resolve_variant(
    prompt_code: str, job_id: str,
) -> Optional[dict]:
    """为该 Job 选定 variant. 返回 {variant_id, version, body, status} 或 None.

    M6: 候选集走 L2 缓存(prompt_cache.get_variants_cached), 本地 hash 分桶不变.
    不缓存单 Job 路由结果.
    """
    candidates = await prompt_cache.get_variants_cached(prompt_code)
    if candidates is None:
        return None

    prompt_id = candidates["prompt_id"]
    canary = candidates.get("canary")
    full = candidates.get("full")

    if canary and _bucket(job_id) < (canary.get("rollout_percent") or 0):
        chosen = canary
    elif full:
        chosen = full
    elif canary:
        # 无 full 但有 canary(异常态, 兜底走 canary)
        chosen = canary
    else:
        # 都没有, 看 current_variant_id
        current_id = candidates.get("current_variant_id")
        if current_id:
            v = await ps.get_variant(current_id)  # 兜底直查, 低频
            return _to_variant_dict(prompt_id, prompt_code, _variant_obj_to_dict(v)) if v else None
        return None

    return _to_variant_dict(prompt_id, prompt_code, chosen)


async def get_shadow_variant(prompt_code: str) -> Optional[dict]:
    """取 rollout_status=shadow 的 variant(D 影子模式). 无则 None.

    M6: 从候选集缓存取.
    """
    candidates = await prompt_cache.get_variants_cached(prompt_code)
    if candidates is None:
        return None
    shadow = candidates.get("shadow")
    if shadow is None:
        return None
    return _to_variant_dict(candidates["prompt_id"], prompt_code, shadow)


def _variant_obj_to_dict(v) -> Optional[dict]:
    """PromptVariant 对象 → 缓存内 dict 形态(兜底 current_variant 直查路径用)."""
    if v is None:
        return None
    return {
        "variant_id": v.id, "version": v.version, "body": v.body,
        "rollout_status": v.rollout_status, "rollout_percent": getattr(v, "rollout_percent", 0),
    }



async def resolve_paired(
    positive_code: str, negative_code: str, job_id: str,
) -> dict:
    """生图需要正向+负向成对. 路由正向后, 取同 prompt 的负向 variant.
    M2 简化: 负向用其 current/full(不单独灰度), 正向走灰度.
    返回 {positive: {...}, negative: {...}}."""
    pos = await resolve_variant(positive_code, job_id)
    neg = await resolve_variant(negative_code, job_id)
    return {"positive": pos, "negative": neg}


__all__ = ["resolve_variant", "resolve_paired"]
