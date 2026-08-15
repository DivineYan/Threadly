"""Analysis API: 触发/查询/对比/回填/快照(M3)."""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from src.database.models import AnalysisResult, Job, Artefact
from src.engine import dao
from src.engine.pipeline import AbortPipeline, PipelineContext, build_default_pipeline
from src.utils import generate_id

router = APIRouter(prefix="/api/v1/analysis", tags=["Analysis"])


class AnalysisRunReq(BaseModel):
    prompt_variant_id: Optional[str] = None  # 口径 variant(可选, A单轮可纯靠query)
    sources: list[str] = []  # 数据源 leaf_code 列表(运营多选); 缺则用模板默认
    query: str = ""  # 运营自然语言需求(A单轮: LLM吃数据按query分析)
    data_range: Optional[dict[str, Any]] = None
    trigger_source: str = "manual"


def _result_dict(r: AnalysisResult) -> dict:
    return {
        "id": r.id, "run_id": r.run_id,
        "snapshot_fingerprint": r.snapshot_fingerprint,
        "prompt_variant_id": r.prompt_variant_id, "prompt_version": r.prompt_version,
        "dag_template_code": r.dag_template_code, "dag_version": r.dag_version,
        "result_type": r.result_type, "result": r.result, "sample_count": r.sample_count,
        "created_at": r.created_at.isoformat() if r.created_at else None,
    }


@router.post("/run")
async def run_analysis(req: AnalysisRunReq) -> dict:
    """手动触发分析. A单轮: 运营选sources + 写query → LLM吃数据按query分析.
    sources/query 透传 Job payload; snapshot 多源fetch; infer 用query+数据调LLM."""
    payload: dict[str, Any] = {"data_range": req.data_range or {}, "query": req.query}
    if req.sources:
        payload["sources"] = req.sources
    ctx = PipelineContext(
        trigger_source=req.trigger_source,
        template_code="analysis_v1",
        input_payload=payload,
        prompt_variant_id_explicit=req.prompt_variant_id,
    )
    try:
        await build_default_pipeline().run(ctx)
    except AbortPipeline as e:
        raise HTTPException(status_code=e.status, detail={"code": e.code, "reason": e.reason})
    if ctx.resolved_job is None:
        raise HTTPException(500, "分析作业未创建")
    return {"job_id": ctx.resolved_job.id, "prompt_variant_id": req.prompt_variant_id}


@router.get("/results")
async def list_results(
    snapshot: Optional[str] = Query(None),
    variant_id: Optional[str] = Query(None),
    limit: int = Query(50, le=200),
) -> dict:
    q = AnalysisResult.select().order_by(AnalysisResult.created_at.desc()).limit(limit)
    if snapshot:
        q = q.where(AnalysisResult.snapshot_fingerprint == snapshot)
    if variant_id:
        q = q.where(AnalysisResult.prompt_variant_id == variant_id)
    rows = await q.aio_execute()
    return {"results": [_result_dict(r) for r in rows], "count": len(rows)}


@router.get("/compare")
async def compare(
    snapshot: str = Query(..., description="快照指纹"),
) -> dict:
    """同快照不同口径对比(决策④a): 查同 fingerprint 的所有 result, 按口径分组."""
    q = AnalysisResult.select().where(
        AnalysisResult.snapshot_fingerprint == snapshot
    ).order_by(AnalysisResult.created_at.asc())
    rows = await q.aio_execute()
    if not rows:
        raise HTTPException(404, f"无快照 {snapshot} 的分析结果")
    variants = []
    for r in rows:
        variants.append({
            "variant_id": r.prompt_variant_id, "version": r.prompt_version,
            "main_cause": (r.result or {}).get("main_cause"),
            "breakdown": (r.result or {}).get("breakdown"),
            "confidence": (r.result or {}).get("confidence"),
            "sample_count": r.sample_count,
        })
    return {"snapshot_fingerprint": snapshot, "variants": variants}


@router.get("/snapshots")
async def list_snapshots(limit: int = Query(20, le=100)) -> dict:
    """查历史快照(回填用). 从 Artefact kind=snapshot 取."""
    q = Artefact.select().where(Artefact.kind == "snapshot").order_by(
        Artefact.created_at.desc()
    ).limit(limit)
    rows = await q.aio_execute()
    snaps = []
    for a in rows:
        p = a.payload or {}
        snaps.append({
            "ref": a.ref, "job_id": a.job_id,
            "fingerprint": p.get("fingerprint"), "sample_count": p.get("sample_count"),
            "snapshot_at": p.get("snapshot_at"),
        })
    return {"snapshots": snaps, "count": len(snaps)}


@router.post("/backfill")
async def backfill(req: dict) -> dict:
    """历史快照 + 新口径重算(F3.8). 取历史 snapshot artefact → 建新分析 Job(指定 variant+快照数据).
    body: {snapshot_fingerprint: "...", prompt_variant_id: "pv_..."}"""
    fp = req.get("snapshot_fingerprint")
    vid = req.get("prompt_variant_id")
    if not fp or not vid:
        raise HTTPException(400, "需 snapshot_fingerprint + prompt_variant_id")
    # 找历史 snapshot artefact
    q = Artefact.select().where(Artefact.kind == "snapshot").limit(50)
    rows = await q.aio_execute()
    snap_art = None
    for a in rows:
        if (a.payload or {}).get("fingerprint") == fp:
            snap_art = a
            break
    if snap_art is None:
        raise HTTPException(404, f"快照 {fp} 不存在或已过 TTL")
    # 建新分析 Job, payload 带历史快照数据(让 snapshot 节点复用)
    ctx = PipelineContext(
        trigger_source="manual",
        template_code="analysis_v1",
        input_payload={"backfill_snapshot": snap_art.payload},
        prompt_variant_id_explicit=vid,
    )
    try:
        await build_default_pipeline().run(ctx)
    except AbortPipeline as e:
        raise HTTPException(status_code=e.status, detail={"code": e.code, "reason": e.reason})
    return {"job_id": ctx.resolved_job.id if ctx.resolved_job else None,
            "backfill_from": fp, "prompt_variant_id": vid}
