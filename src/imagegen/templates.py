"""生图工作流模板(image_gen_v1).

DAG(主链 + 影子旁路, 决策 D 影子模式 b2):
  extract_info → generate_image → compliance_review → publish          (主链, 发布)
             ↘ generate_image_shadow → compliance_review_shadow        (影子旁路, 不发布)
影子节点 variant_role=shadow, handler 用 ctx.prompt_variant_shadow;
无 shadow variant 时影子节点返 skipped(不跑).
prompt_code 由 generate_image 节点 leaf_config 声明, 中间件提取后灰度路由.
"""

from __future__ import annotations

IMAGE_GEN_V1 = {
    "code": "image_gen_v1",
    "business": "image",
    "version": 2,  # v2: 加影子旁路分支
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
                            "prompt_code": "product_image_main", "variant_role": "main"},
            "retry": 3, "timeout_ms": 60000,
            "failure_policy": {"type": "retry", "max_iter": 3},
        },
        {
            "node_id": "compliance_review",
            "kind": "compliance_review",
            "leaf_config": {"variant_role": "main"},
            "retry": 0, "timeout_ms": 5000,
            "failure_policy": {"type": "abort"},
        },
        {
            "node_id": "publish",
            "kind": "publish",
            "leaf_config": {"leaf_ref": "shopify_api", "action": "upload_media", "variant_role": "main"},
            "retry": 2, "timeout_ms": 20000,
            "failure_policy": {"type": "retry", "max_iter": 2},
        },
        # 影子旁路(D b2): 从 extract 分出, 止于 compliance_review_shadow, 不接 publish
        {
            "node_id": "generate_image_shadow",
            "kind": "generate_image",
            "leaf_config": {"leaf_ref": "imagegen_mock", "action": "generate",
                            "prompt_code": "product_image_main", "variant_role": "shadow"},
            "retry": 1, "timeout_ms": 60000,
            "failure_policy": {"type": "skip"},  # 影子失败/skip 不影响主链
        },
        {
            "node_id": "compliance_review_shadow",
            "kind": "compliance_review",
            "leaf_config": {"variant_role": "shadow"},
            "retry": 0, "timeout_ms": 5000,
            "failure_policy": {"type": "skip"},
        },
    ],
    "edges": [
        # 主链
        {"from": "extract_info", "to": "generate_image", "type": "seq"},
        {"from": "extract_info", "to": "generate_image_shadow", "type": "seq"},  # 并行分出
        {"from": "generate_image", "to": "compliance_review", "type": "seq"},
        {"from": "compliance_review", "to": "publish", "type": "seq"},
        # 影子旁路(止于此, 不接 publish)
        {"from": "generate_image_shadow", "to": "compliance_review_shadow", "type": "seq"},
    ],
}


async def seed_template() -> None:
    """灌/更新模板. v2 升级: 若已存在 v1, 更新 nodes/edges/version."""
    from src.database.models import WorkflowTemplate
    existing = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == IMAGE_GEN_V1["code"])
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=IMAGE_GEN_V1["code"], business=IMAGE_GEN_V1["business"],
            version=IMAGE_GEN_V1["version"], nodes=IMAGE_GEN_V1["nodes"],
            edges=IMAGE_GEN_V1["edges"], is_active=True, created_by="system",
        )
    elif existing.version < IMAGE_GEN_V1["version"]:
        await WorkflowTemplate.update(
            version=IMAGE_GEN_V1["version"], nodes=IMAGE_GEN_V1["nodes"],
            edges=IMAGE_GEN_V1["edges"],
        ).where(WorkflowTemplate.code == IMAGE_GEN_V1["code"]).aio_execute()


__all__ = ["IMAGE_GEN_V1", "seed_template"]
