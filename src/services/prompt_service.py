"""Prompt/PromptVariant CRUD + 灰度状态管理(F2.2/F2.3/F2.7).

灰度状态机(rollout_status): draft → canary → full → retired; 可 rollback.
秒级回滚: 把 current_variant_id 切回上个 full variant + 置新 variant retired.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional, Sequence

from src.database.models import Prompt, PromptVariant
from src.utils import generate_id


# ---- Prompt ----

async def create_prompt(
    code: str, name: str, kind: str, created_by: str,
    *, geo: Optional[str] = None, country: Optional[str] = None,
    product_type: Optional[str] = None,
) -> Prompt:
    return await Prompt.aio_create(
        id=generate_id("pmt_"), code=code, name=name, kind=kind,
        created_by=created_by, geo=geo, country=country, product_type=product_type,
        is_active=True, current_variant_id=None,
    )


async def get_prompt(code: str) -> Optional[Prompt]:
    return await Prompt.aio_get_or_none(Prompt.code == code)


async def get_prompt_by_id(prompt_id: str) -> Optional[Prompt]:
    return await Prompt.aio_get_or_none(Prompt.id == prompt_id)


async def list_prompts(*, kind: Optional[str] = None) -> Sequence[Prompt]:
    q = Prompt.select().where(Prompt.is_active == True)  # noqa: E712
    if kind:
        q = q.where(Prompt.kind == kind)
    return await q.aio_execute()


# ---- Variant ----

async def create_variant(
    prompt_id: str, version: str, body: str,
    *, description: Optional[str] = None,
) -> PromptVariant:
    return await PromptVariant.aio_create(
        id=generate_id("pv_"), prompt_id=prompt_id, version=version, body=body,
        description=description, rollout_status="draft", rollout_percent=0,
    )


async def get_variant(variant_id: str) -> Optional[PromptVariant]:
    return await PromptVariant.aio_get_or_none(PromptVariant.id == variant_id)


async def delete_variant(variant_id: str) -> int:
    """删 variant(直接删; analysis_result 引用留历史不级联). 返回删除行数."""
    return await PromptVariant.delete().where(PromptVariant.id == variant_id).aio_execute()


async def list_variants(prompt_id: str) -> Sequence[PromptVariant]:
    q = PromptVariant.select().where(PromptVariant.prompt_id == prompt_id)
    return await q.aio_execute()


async def get_full_variant(prompt_id: str) -> Optional[PromptVariant]:
    """当前全量 variant(rollout_status=full)."""
    return await PromptVariant.aio_get_or_none(
        (PromptVariant.prompt_id == prompt_id) & (PromptVariant.rollout_status == "full")
    )


async def get_canary_variant(prompt_id: str) -> Optional[PromptVariant]:
    """当前 canary variant(rollout_status=canary)."""
    return await PromptVariant.aio_get_or_none(
        (PromptVariant.prompt_id == prompt_id) & (PromptVariant.rollout_status == "canary")
    )


async def update_variant_rollout(
    variant_id: str, status: str, *, percent: Optional[int] = None,
) -> int:
    """改灰度状态. canary 需带 percent(0-100)."""
    fields: dict[str, Any] = {
        "rollout_status": status, "updated_at": datetime.now(timezone.utc),
    }
    if percent is not None:
        fields["rollout_percent"] = max(0, min(100, percent))
    return await PromptVariant.update(**fields).where(
        PromptVariant.id == variant_id
    ).aio_execute()


async def set_current_variant(prompt_code: str, variant_id: Optional[str]) -> int:
    """改 Prompt.current_variant_id(全量生效)."""
    return await Prompt.update(
        current_variant_id=variant_id, updated_at=datetime.now(timezone.utc),
    ).where(Prompt.code == prompt_code).aio_execute()


async def rollback(prompt_code: str) -> dict[str, Any]:
    """秒级回滚: canary variant → retired; current_variant_id 切回旧 full(若有).
    返回 {rolled_back_to, retired_variant}."""
    prompt = await get_prompt(prompt_code)
    if prompt is None:
        raise ValueError(f"prompt {prompt_code} 不存在")
    canary = await get_canary_variant(prompt.id)
    full = await get_full_variant(prompt.id)
    result: dict[str, Any] = {"rolled_back_to": None, "retired_variant": None}
    if canary:
        await update_variant_rollout(canary.id, "retired")
        result["retired_variant"] = canary.id
    # current 切回 full variant(它本来就该是 current; 防御性写回)
    if full:
        await set_current_variant(prompt_code, full.id)
        result["rolled_back_to"] = full.id
    return result


async def record_feedback(
    variant_id: str, metrics: dict[str, Any],
) -> int:
    """反馈回流(F2.5 占位): 写入 variant.metrics(merge)."""
    v = await get_variant(variant_id)
    existing = (v.metrics if v and v.metrics else {}) if v else {}
    merged = {**existing, **metrics}
    return await PromptVariant.update(
        metrics=merged, updated_at=datetime.now(timezone.utc),
    ).where(PromptVariant.id == variant_id).aio_execute()


__all__ = [
    "create_prompt", "get_prompt", "get_prompt_by_id", "list_prompts",
    "create_variant", "get_variant", "delete_variant", "list_variants",
    "get_full_variant", "get_canary_variant",
    "update_variant_rollout", "set_current_variant", "rollback", "record_feedback",
]
