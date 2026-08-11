"""Trigger API: webhook 入口 + 触发器管理.

webhook 幂等靠 pipeline 的 mw_idempotency(idempotency_key = f"{trigger_code}:{event_id}").
M1 webhook 签名校验占位(SHOPIFY 等 M2 接真签名).
"""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from src.engine import dao
from src.engine.pipeline import AbortPipeline, PipelineContext, build_default_pipeline
from src.leaf import registry as leaf_registry
from src.utils import generate_id

router = APIRouter(prefix="/api/v1", tags=["Trigger"])


# ---- webhook 入口 ----

@router.post("/trigger/webhook/{trigger_code}")
async def webhook(trigger_code: str, request: Request) -> dict[str, Any]:
    """平台 webhook: 查 Trigger → 校验(占位) → 经管道建 Job.
    幂等: 同 (trigger_code, event_id) 不重复建."""
    from src.database.models import Trigger
    trig = await Trigger.aio_get_or_none(Trigger.code == trigger_code)
    if trig is None or not trig.is_active:
        raise HTTPException(status_code=404, detail="trigger not found")
    payload = await request.json()
    event_id = payload.get("event_id") or payload.get("id") or generate_id("ev_")
    ctx = PipelineContext(
        trigger_source="webhook",
        trigger_ref=event_id,
        idempotency_key=f"{trigger_code}:{event_id}",
        template_code=trig.template_code,
        input_payload=payload,
    )
    try:
        await build_default_pipeline().run(ctx)
    except AbortPipeline as e:
        raise HTTPException(status_code=e.status, detail={"code": e.code, "reason": e.reason})
    return {"job_id": ctx.resolved_job.id if ctx.resolved_job else None,
            "idempotent_hit": ctx.existing_job_id is not None}


# ---- 触发器管理 ----

class TriggerCreate(BaseModel):
    code: str
    type: str = "webhook"
    template_code: str
    config: dict[str, Any] = Field(default_factory=dict)


@router.post("/triggers")
async def create_trigger(req: TriggerCreate) -> dict[str, Any]:
    from src.database.models import Trigger
    existing = await Trigger.aio_get_or_none(Trigger.code == req.code)
    if existing is not None:
        raise HTTPException(status_code=409, detail="trigger code 已存在")
    t = await Trigger.aio_create(
        id=generate_id("tr_"), code=req.code, type=req.type,
        template_code=req.template_code, config=req.config, is_active=True,
    )
    return {"id": t.id, "code": t.code}


@router.get("/triggers")
async def list_triggers() -> dict[str, Any]:
    from src.database.models import Trigger
    rows = await Trigger.select().where(Trigger.is_active == True).aio_execute()  # noqa: E712
    return {"triggers": [{"id": t.id, "code": t.code, "type": t.type,
                           "template_code": t.template_code} for t in rows]}


# ---- 叶子注册管理(运营用) ----

class LeafCreate(BaseModel):
    code: str
    kind: str
    base_url: str
    auth_config: Optional[dict[str, Any]] = None
    timeout_ms: int = 30000
    retry: int = 0
    fallback_leaf_code: Optional[str] = None


@router.post("/leaves")
async def create_leaf(req: LeafCreate) -> dict[str, str]:
    await leaf_registry.create_leaf(
        code=req.code, kind=req.kind, base_url=req.base_url,
        auth_config=req.auth_config, enabled=True,
        circuit_state="closed", failure_count=0,
        timeout_ms=req.timeout_ms, retry=req.retry,
        fallback_leaf_code=req.fallback_leaf_code,
    )
    return {"status": "created"}


@router.post("/leaves/{code}/reset-circuit")
async def reset_circuit(code: str) -> dict[str, str]:
    n = await leaf_registry.reset_circuit(code)
    if n == 0:
        raise HTTPException(status_code=404, detail="leaf not found")
    return {"status": "reset"}
