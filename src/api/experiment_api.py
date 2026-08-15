"""Prompt A/B 实验启动与进度查询。"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from src.database.models import Product, PromptExperiment
from src.services import prompt_service
from src.services.experiment_service import create_experiment, get_experiment_detail

router = APIRouter(tags=["Experiment"])


class ExperimentArm(BaseModel):
    name: str
    variant_id: str
    percent: int = Field(ge=1, le=100)


class ExperimentCreate(BaseModel):
    name: str
    mode: str = "ab"
    arms: list[ExperimentArm]
    product_ids: list[str]
    channel_ref: str | None = None


@router.post("/api/v1/prompts/{code}/experiments")
async def start_experiment(code: str, req: ExperimentCreate) -> dict:
    prompt = await prompt_service.get_prompt(code)
    if prompt is None:
        raise HTTPException(404, "prompt 不存在")
    if not req.product_ids:
        raise HTTPException(400, "至少选择一个产品")
    if req.mode not in {"ab", "full"}:
        raise HTTPException(400, "实验模式仅支持 ab 或 full")
    if req.mode == "ab" and sum(arm.percent for arm in req.arms) != 100:
        raise HTTPException(400, "A/B 流量之和必须为 100%")
    if req.mode == "full" and len(req.arms) != 1:
        raise HTTPException(400, "全量实验只能选择一个版本")
    variants = []
    for arm in req.arms:
        variant = await prompt_service.get_variant(arm.variant_id)
        if variant is None or variant.prompt_id != prompt.id or variant.rollout_status == "retired":
            raise HTTPException(400, f"版本不可用于实验: {arm.variant_id}")
        variants.append((arm.name, arm.variant_id, arm.percent))
    products = await Product.select().where(Product.id.in_(req.product_ids), Product.is_active == True).aio_execute()  # noqa: E712
    if len(products) != len(set(req.product_ids)):
        raise HTTPException(400, "存在不可用产品")
    experiment = await create_experiment(prompt_id=prompt.id, name=req.name, mode=req.mode, arms=variants, products=[{"id": p.id, "sku": p.sku, "name": p.name, "category": p.category, "market": p.market, "source_image_data_url": p.source_image_data_url} for p in products], channel_ref=req.channel_ref)
    return {"experiment": await get_experiment_detail(experiment)}


@router.get("/api/v1/experiments/{experiment_id}")
async def get_experiment(experiment_id: str) -> dict:
    experiment = await PromptExperiment.aio_get_or_none(PromptExperiment.id == experiment_id)
    if experiment is None:
        raise HTTPException(404, "实验不存在")
    return {"experiment": await get_experiment_detail(experiment)}
