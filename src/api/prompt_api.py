"""Prompt API: 版本管理 + 灰度状态 + 回滚 + 对照(F2.2/F2.3/F2.6/F2.7)."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.database.models import Artefact
from src.services import prompt_service as ps
from src.services import prompt_cache  # M6: 候选集 L2 失效

router = APIRouter(prefix="/api/v1/prompts", tags=["Prompt"])


class PromptCreate(BaseModel):
    code: str
    name: str
    kind: str  # image_positive/image_negative
    created_by: str = "ops"
    geo: Optional[str] = None
    country: Optional[str] = None
    product_type: Optional[str] = None


class VariantCreate(BaseModel):
    version: str
    body: str
    description: Optional[str] = None


class RolloutReq(BaseModel):
    status: str  # canary/full/retired/draft
    percent: Optional[int] = Field(None, ge=0, le=100)


class FeedbackReq(BaseModel):
    variant_id: str
    job_id: Optional[str] = None
    metrics: dict[str, Any]  # {orders, likes, ctr, returns}


def _prompt_dict(p) -> dict:
    return {"id": p.id, "code": p.code, "name": p.name, "kind": p.kind,
            "current_variant_id": p.current_variant_id,
            "geo": p.geo, "country": p.country, "is_active": p.is_active}


def _variant_dict(v) -> dict:
    return {"id": v.id, "prompt_id": v.prompt_id, "version": v.version,
            "body": v.body, "description": v.description,
            "rollout_status": v.rollout_status, "rollout_percent": v.rollout_percent,
            "metrics": v.metrics}


# ---- Prompt CRUD ----

VALID_KINDS = {"image_positive", "image_negative", "analysis_attribution"}


@router.post("")
async def create_prompt(req: PromptCreate) -> dict:
    if req.kind not in VALID_KINDS:
        raise HTTPException(400, f"kind 非法, 允许: {', '.join(VALID_KINDS)}")
    existing = await ps.get_prompt(req.code)
    if existing is not None:
        raise HTTPException(409, "prompt code 已存在")
    p = await ps.create_prompt(req.code, req.name, req.kind, req.created_by,
                               geo=req.geo, country=req.country, product_type=req.product_type)
    return {"prompt": _prompt_dict(p)}


@router.get("")
async def list_prompts(kind: Optional[str] = None) -> dict:
    rows = await ps.list_prompts(kind=kind)
    return {"prompts": [_prompt_dict(p) for p in rows]}


@router.get("/{code}")
async def get_prompt(code: str) -> dict:
    p = await ps.get_prompt(code)
    if p is None:
        raise HTTPException(404, "prompt 不存在")
    variants = await ps.list_variants(p.id)
    return {"prompt": _prompt_dict(p), "variants": [_variant_dict(v) for v in variants]}


# ---- Variant CRUD ----

@router.post("/{code}/variants")
async def create_variant(code: str, req: VariantCreate) -> dict:
    p = await ps.get_prompt(code)
    if p is None:
        raise HTTPException(404, "prompt 不存在")
    v = await ps.create_variant(p.id, req.version, req.body, description=req.description)
    # 若该 prompt 还无 current/full variant, 首个直接设 draft(运营手动 rollout full)
    await prompt_cache.invalidate(code)  # M6: 失效候选集 L2
    return {"variant": _variant_dict(v)}


@router.delete("/{code}/variants/{variant_id}")
async def delete_variant(code: str, variant_id: str) -> dict:
    """删 variant(运营清理废弃口径). 直接删, analysis_result 引用留历史不级联."""
    p = await ps.get_prompt(code)
    if p is None:
        raise HTTPException(404, "prompt 不存在")
    v = await ps.get_variant(variant_id)
    if v is None or v.prompt_id != p.id:
        raise HTTPException(404, "variant 不存在")
    n = await ps.delete_variant(variant_id)
    await prompt_cache.invalidate(code)  # M6: 失效候选集 L2
    return {"status": "deleted", "deleted": n}


@router.post("/{code}/variants/{variant_id}/rollout")
async def rollout_variant(code: str, variant_id: str, req: RolloutReq) -> dict:
    """改灰度状态. canary→小流量; full→全量(并设 current_variant_id); retired→下线.
    full 时自动把旧 full 降为 retired(保证同时只有一个 full)."""
    p = await ps.get_prompt(code)
    if p is None:
        raise HTTPException(404, "prompt 不存在")
    v = await ps.get_variant(variant_id)
    if v is None or v.prompt_id != p.id:
        raise HTTPException(404, "variant 不存在")
    if req.status == "canary" and req.percent is None:
        raise HTTPException(400, "canary 需带 percent")
    # full: 旧 full 降 retired, 新设 full, current 切新
    if req.status == "full":
        old_full = await ps.get_full_variant(p.id)
        if old_full and old_full.id != variant_id:
            await ps.update_variant_rollout(old_full.id, "retired")
        await ps.update_variant_rollout(variant_id, "full", percent=100)
        await ps.set_current_variant(code, variant_id)
    elif req.status == "canary":
        # 旧 canary 降 retired(同时只一个 canary)
        old_canary = await ps.get_canary_variant(p.id)
        if old_canary and old_canary.id != variant_id:
            await ps.update_variant_rollout(old_canary.id, "retired")
        await ps.update_variant_rollout(variant_id, "canary", percent=req.percent)
    else:  # draft/retired
        await ps.update_variant_rollout(variant_id, req.status)
    v = await ps.get_variant(variant_id)
    await prompt_cache.invalidate(code)  # M6: 失效候选集 L2
    return {"variant": _variant_dict(v)}


@router.post("/{code}/rollback")
async def rollback_prompt(code: str) -> dict:
    """秒级回滚: canary→retired, current 切回上个 full."""
    try:
        res = await ps.rollback(code)
    except ValueError as e:
        raise HTTPException(404, str(e))
    if not res["retired_variant"]:
        raise HTTPException(400, "无 canary variant 可回滚")
    await prompt_cache.invalidate(code)  # M6: 失效候选集 L2
    return {"status": "rolled_back", **res}


@router.get("/{code}/variants/compare")
async def compare_variants(code: str) -> dict:
    """灰度对照(F2.6): 各 variant metrics + Job 数(占位)."""
    p = await ps.get_prompt(code)
    if p is None:
        raise HTTPException(404, "prompt 不存在")
    variants = await ps.list_variants(p.id)
    return {"variants": [
        {"id": v.id, "version": v.version, "rollout_status": v.rollout_status,
         "rollout_percent": v.rollout_percent, "metrics": v.metrics or {}}
        for v in variants
    ]}


# ---- 反馈回流(F2.5 占位) ----

@router.post("/{code}/feedback")
async def record_feedback(code: str, req: FeedbackReq) -> dict:
    p = await ps.get_prompt(code)
    if p is None:
        raise HTTPException(404, "prompt 不存在")
    v = await ps.get_variant(req.variant_id)
    if v is None or v.prompt_id != p.id:
        raise HTTPException(404, "variant 不存在")
    await ps.record_feedback(req.variant_id, req.metrics)
    return {"status": "recorded"}


# ---- 图查看(M4: 运营看生图结果) ----

@router.get("/{code}/variants/{variant_id}/images")
async def get_variant_images(code: str, variant_id: str, limit: int = 12) -> dict:
    """查该 variant 生成的图 artefact(前端展示图网格).
    Artefact kind=image, payload.variant_id 匹配. 返回 url + prompt_actual + 种子."""
    q = (
        Artefact.select()
        .where(Artefact.kind == "image")
        .order_by(Artefact.created_at.desc())
        .limit(limit * 3)  # 多取些再过滤(payload 匹配在 Python)
    )
    rows = await q.aio_execute()
    images = []
    for a in rows:
        payload = a.payload or {}
        if payload.get("variant_id") != variant_id:
            continue
        # shadow 图标记
        is_shadow = bool(payload.get("shadow"))
        url = a.url or ""
        # mock 图 URL 是相对路径 /static/..., 前端直接用; 真图同理
        images.append({
            "ref": a.ref,
            "url": url,
            "prompt_actual": payload.get("prompt_actual", ""),
            "shadow": is_shadow,
            "job_id": a.job_id,
            "created_at": a.created_at.isoformat() if a.created_at else None,
        })
        if len(images) >= limit:
            break
    return {"variant_id": variant_id, "images": images, "count": len(images)}
