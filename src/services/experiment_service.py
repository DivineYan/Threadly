"""Prompt 实验的稳定分组和运行状态计算。"""

from __future__ import annotations

from hashlib import sha256
from itertools import accumulate
from typing import Any, Iterable

from src.database.models import ExperimentAssignment, PromptExperiment
from src.engine import dao
from src.engine.pipeline import PipelineContext, build_default_pipeline
from src.utils import generate_id


def assign_products(
    experiment_id: str,
    products: Iterable[dict[str, Any]],
    arms: list[tuple[str, str, int]],
) -> Iterable[dict[str, Any]]:
    """按 experiment_id + SKU 稳定地把产品分给一个互斥版本组。"""
    if not arms or sum(weight for _, _, weight in arms) != 100:
        raise ValueError("A/B 流量之和必须为 100%")
    if any(weight <= 0 for _, _, weight in arms):
        raise ValueError("A/B 流量必须大于 0%")

    thresholds = list(accumulate(weight for _, _, weight in arms))
    for product in products:
        sku = str(product["sku"])
        bucket = int(sha256(f"{experiment_id}:{sku}".encode()).hexdigest(), 16) % 100
        arm_index = next(index for index, threshold in enumerate(thresholds) if bucket < threshold)
        arm, variant_id, _ = arms[arm_index]
        yield {**product, "arm": arm, "variant_id": variant_id}


def derive_experiment_status(job_statuses: Iterable[str], *, has_metric_snapshot: bool) -> str:
    """从冻结 SKU 对应的 Job 终态推导实验聚合状态。"""
    statuses = list(job_statuses)
    if not statuses or all(status in {"failed", "cancelled", "timeout"} for status in statuses):
        return "failed"
    if any(status in {"running", "pending"} for status in statuses):
        return "running"
    if any(status == "queued" for status in statuses):
        return "queued"
    return "completed" if has_metric_snapshot else "collecting"


async def create_experiment(
    *, prompt_id: str, name: str, mode: str, arms: list[tuple[str, str, int]], products: list[dict[str, Any]], channel_ref: str | None,
) -> PromptExperiment:
    """冻结产品与分流，并用显式 Prompt variant 创建每个 SKU 的 Job。"""
    experiment_id = generate_id("exp_")
    assignments = list(assign_products(experiment_id, products, arms))
    experiment = await PromptExperiment.aio_create(
        id=experiment_id, prompt_id=prompt_id, name=name, mode=mode,
        arms=[{"name": arm, "variant_id": variant_id, "percent": percent} for arm, variant_id, percent in arms],
        channel_ref=channel_ref, status="queued",
    )
    for assigned in assignments:
        payload = {
            "product_name": assigned.get("name") or assigned["sku"],
            "category": assigned.get("category") or "",
            "country": assigned.get("market") or "",
            "product_image_url": assigned.get("source_image_data_url") or "",
            "experiment_id": experiment_id,
            "sku": assigned["sku"],
        }
        ctx = PipelineContext(
            trigger_source="manual", template_code="image_gen_v1", input_payload=payload,
            idempotency_key=f"{experiment_id}:{assigned['sku']}", prompt_variant_id_explicit=assigned["variant_id"],
        )
        await build_default_pipeline().run(ctx)
        job = ctx.resolved_job
        await ExperimentAssignment.aio_create(
            id=generate_id("ea_"), experiment_id=experiment_id, product_id=assigned["id"], sku=assigned["sku"],
            arm=assigned["arm"], variant_id=assigned["variant_id"], product_snapshot={k: assigned.get(k) for k in ("sku", "name", "category", "market", "source_image_data_url")},
            job_id=job.id if job else None, status=job.status if job else "failed", error=None if job else "job 创建失败",
        )
    return experiment


async def get_experiment_detail(experiment: PromptExperiment) -> dict[str, Any]:
    assignments = await ExperimentAssignment.select().where(ExperimentAssignment.experiment_id == experiment.id).aio_execute()
    jobs = {assignment.job_id: await dao.get_job(assignment.job_id) for assignment in assignments if assignment.job_id}
    statuses = [jobs[assignment.job_id].status if assignment.job_id in jobs and jobs[assignment.job_id] else assignment.status for assignment in assignments]
    status = derive_experiment_status(statuses, has_metric_snapshot=False)
    return {"id": experiment.id, "name": experiment.name, "status": status, "arms": experiment.arms, "progress": {state: statuses.count(state) for state in sorted(set(statuses))}, "assignments": [{"sku": a.sku, "arm": a.arm, "variant_id": a.variant_id, "job_id": a.job_id, "status": statuses[index], "error": a.error} for index, a in enumerate(assignments)]}


__all__ = ["assign_products", "derive_experiment_status", "create_experiment", "get_experiment_detail"]
