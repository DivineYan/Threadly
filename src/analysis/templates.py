"""分析工作流模板(analysis_v1).

DAG: snapshot → cleanse → shard → infer(分片并发) → aggregate → persist
prompt_code 由 infer 节点声明, 口径 variant 运营指定(不走 M2 哈希分桶).
"""

from __future__ import annotations

ANALYSIS_V1 = {
    "code": "analysis_v1",
    "business": "analysis",
    "version": 2,  # v2: snapshot 接 shopee_review adapter(多源取数)
    "is_active": True,
    "nodes": [
        {
            "node_id": "snapshot",
            "kind": "snapshot",
            "leaf_config": {"sources": [
                {"leaf_ref": "shopee_review", "action": "fetch"},
            ]},
            "retry": 0, "timeout_ms": 30000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "cleanse",
            "kind": "cleanse",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 10000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "shard",
            "kind": "shard",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 10000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "infer",
            "kind": "infer",
            "leaf_config": {"prompt_code": "review_attribution"},
            "retry": 2, "timeout_ms": 300000,  # 5min, 分片并发可能久
            "failure_policy": {"type": "retry", "max_iter": 2},
        },
        {
            "node_id": "aggregate",
            "kind": "aggregate",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 10000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "persist",
            "kind": "persist",
            "leaf_config": {"dag_template_code": "analysis_v1", "dag_version": 1},
            "retry": 1, "timeout_ms": 10000,
            "failure_policy": {"type": "retry", "max_iter": 1},
        },
    ],
    "edges": [
        {"from": "snapshot", "to": "cleanse", "type": "seq"},
        {"from": "cleanse", "to": "shard", "type": "seq"},
        {"from": "shard", "to": "infer", "type": "seq"},
        {"from": "infer", "to": "aggregate", "type": "seq"},
        {"from": "aggregate", "to": "persist", "type": "seq"},
    ],
}


async def seed_template() -> None:
    from src.database.models import WorkflowTemplate
    existing = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == ANALYSIS_V1["code"])
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=ANALYSIS_V1["code"], business=ANALYSIS_V1["business"],
            version=ANALYSIS_V1["version"], nodes=ANALYSIS_V1["nodes"],
            edges=ANALYSIS_V1["edges"], is_active=True, created_by="system",
        )


__all__ = ["ANALYSIS_V1", "seed_template"]
