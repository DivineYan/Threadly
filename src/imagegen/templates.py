"""生图工作流模板(image_gen_v1).

DAG: extract_info → generate_image → compliance_review → publish
     (compliance blocked → 回 generate_image 循环, max_iter 达上限人工)
prompt_code 由 generate_image 节点 leaf_config 声明, 中间件提取后灰度路由.
"""

from __future__ import annotations

IMAGE_GEN_V1 = {
    "code": "image_gen_v1",
    "business": "image",
    "version": 1,
    "is_active": True,
    "nodes": [
        {
            "node_id": "extract_info",
            "kind": "extract_info",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 5000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "generate_image",
            "kind": "generate_image",
            "leaf_config": {"leaf_ref": "imagegen_mock", "action": "generate",
                            "prompt_code": "product_image_main"},
            "retry": 3, "timeout_ms": 60000,
            "failure_policy": {"type": "retry", "max_iter": 3},
        },
        {
            "node_id": "compliance_review",
            "kind": "compliance_review",
            "leaf_config": {},
            "retry": 0, "timeout_ms": 5000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "publish",
            "kind": "publish",
            "leaf_config": {"leaf_ref": "shopify_api", "action": "upload_media"},
            "retry": 2, "timeout_ms": 20000,
            "failure_policy": {"type": "retry", "max_iter": 2},
        },
    ],
    "edges": [
        {"from": "extract_info", "to": "generate_image", "type": "seq"},
        {"from": "generate_image", "to": "compliance_review", "type": "seq"},
        {"from": "compliance_review", "to": "publish", "type": "seq"},
        # 循环回边声明(compliance blocked → 回 generate; runner 看到合规值 blocked 的轮次重新进入 generate)
    ],
}


async def seed_template() -> None:
    from src.database.models import WorkflowTemplate
    existing = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == IMAGE_GEN_V1["code"])
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=IMAGE_GEN_V1["code"], business=IMAGE_GEN_V1["business"],
            version=IMAGE_GEN_V1["version"], nodes=IMAGE_GEN_V1["nodes"],
            edges=IMAGE_GEN_V1["edges"], is_active=True, created_by="system",
        )


__all__ = ["IMAGE_GEN_V1", "seed_template"]
