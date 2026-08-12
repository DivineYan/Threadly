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


def _bucket(job_id: str) -> int:
    """稳定分桶 0-99."""
    h = hashlib.sha256(job_id.encode()).hexdigest()
    return int(h[:8], 16) % 100


async def resolve_variant(
    prompt_code: str, job_id: str,
) -> Optional[dict]:
    """为该 Job 选定 variant. 返回 {variant_id, version, body, status} 或 None."""
    prompt = await ps.get_prompt(prompt_code)
    if prompt is None:
        return None

    canary = await ps.get_canary_variant(prompt.id)
    full = await ps.get_full_variant(prompt.id)

    if canary and _bucket(job_id) < canary.rollout_percent:
        chosen = canary
    elif full:
        chosen = full
    elif canary:
        # 无 full 但有 canary(异常态, 兜底走 canary)
        chosen = canary
    else:
        # 都没有, 看 current_variant_id
        if prompt.current_variant_id:
            v = await ps.get_variant(prompt.current_variant_id)
            chosen = v
        else:
            return None

    return {
        "prompt_id": prompt.id,
        "prompt_code": prompt.code,
        "variant_id": chosen.id,
        "version": chosen.version,
        "body": chosen.body,
        "rollout_status": chosen.rollout_status,
    }


async def get_shadow_variant(prompt_code: str) -> Optional[dict]:
    """取 rollout_status=shadow 的 variant(D 影子模式). 无则 None."""
    prompt = await ps.get_prompt(prompt_code)
    if prompt is None:
        return None
    q = PromptVariant.select().where(
        (PromptVariant.prompt_id == prompt.id)
        & (PromptVariant.rollout_status == "shadow")
    )
    rows = await q.aio_execute()
    if not rows:
        return None
    v = rows[0]
    return {
        "prompt_id": prompt.id, "prompt_code": prompt.code,
        "variant_id": v.id, "version": v.version, "body": v.body,
        "rollout_status": "shadow",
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
