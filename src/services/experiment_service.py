"""Prompt 实验的稳定分组和运行状态计算。"""

from __future__ import annotations

from hashlib import sha256
from itertools import accumulate
from typing import Any, Iterable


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


__all__ = ["assign_products", "derive_experiment_status"]
