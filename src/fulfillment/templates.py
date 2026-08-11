"""履约工作流模板定义(fulfillment_v1).

对应 m1-ddl.md §2.2 的 nodes/edges 结构. 运营通过 API 写入 DB;
本文件提供种子常量供 migrate / 初始化脚本灌入.
DAG: sync → compliance → split → logistics → echoback → reconcile
     (compliance blocked → gate; logistics failed → loop 切承运商)
"""

from __future__ import annotations

FULFILLMENT_V1 = {
    "code": "fulfillment_v1",
    "business": "fulfillment",
    "version": 1,
    "is_active": True,
    "nodes": [
        {
            "node_id": "sync",
            "kind": "sync",
            "leaf_config": {"leaf_ref": "shopify_api", "action": "get_order"},
            "retry": 0, "timeout_ms": 30000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "compliance",
            "kind": "compliance",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 5000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "split",
            "kind": "split",
            "leaf_config": {"leaf_ref": "inventory_api", "action": "lock"},
            "retry": 1, "timeout_ms": 15000,
            "failure_policy": {"type": "retry", "max_iter": 1},
        },
        {
            "node_id": "logistics",
            "kind": "logistics",
            "leaf_config": {"leaf_ref": "logistics_4px", "action": "create_waybill"},
            "retry": 3, "timeout_ms": 30000,
            "failure_policy": {"type": "fallback", "to": "logistics_yunexpress", "max_iter": 3},
        },
        {
            "node_id": "echoback",
            "kind": "echoback",
            "leaf_config": {"leaf_ref": "shopify_api", "action": "update_tracking"},
            "retry": 2, "timeout_ms": 20000,
            "failure_policy": {"type": "retry", "max_iter": 2},
        },
        {
            "node_id": "reconcile",
            "kind": "reconcile",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 10000,
            "failure_policy": {"type": "skip"},
        },
    ],
    "edges": [
        {"from": "sync", "to": "compliance", "type": "seq"},
        {"from": "compliance", "to": "split", "type": "seq"},
        {"from": "split", "to": "logistics", "type": "seq"},
        {"from": "logistics", "to": "echoback", "type": "seq"},
        {"from": "echoback", "to": "reconcile", "type": "seq"},
        # 循环绕回边(logistics 失败时 runner._maybe_retry 新建 attempt++ 实例, 此边仅声明语义)
    ],
}


async def seed_template() -> None:
    """把模板灌入 DB(若不存在). 供初始化/测试用."""
    from src.database.models import WorkflowTemplate
    existing = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == FULFILLMENT_V1["code"])
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=FULFILLMENT_V1["code"],
            business=FULFILLMENT_V1["business"],
            version=FULFILLMENT_V1["version"],
            nodes=FULFILLMENT_V1["nodes"],
            edges=FULFILLMENT_V1["edges"],
            is_active=True,
            created_by="system",
        )


__all__ = ["FULFILLMENT_V1", "seed_template"]
