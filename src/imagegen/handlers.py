"""生图 DAG 节点 handler(M2 业务).

4 个: extract_info / generate_image / compliance_review / publish.
- generate_image: 读 ctx.prompt_variant(灰度路由绑定)的模板 body, 填商品变量(决策⑦B)拼实际 prompt → 调生图叶子.
- compliance_review: 每次生成前检拼装后 prompt 文本(决策⑧), 命中即 blocked(决策⑥).
- 循环: 不合规回 generate(max_iter), 达上限人工 gate.
幂等: generate 存 image_url checkpoint; publish 存 "published".
"""

from __future__ import annotations

import re
from typing import Any

from loguru import logger as log

from src.engine.node_handler import NodeContext, NodeResult, NodeHandler, register_handler
from src.imagegen.compliance import check_text
from src.leaf.client import LeafCallError, leaf_client


def _render_template(body: str, vars_: dict[str, Any]) -> str:
    """模板拼装(决策⑦B): {product_name}/{category}/{country} 等占位填值.
    未提供的占位保留不动(handler 不报错, 让生图/linter 看到原文)."""
    try:
        return body.format(**vars_)
    except (KeyError, IndexError):
        # 有占位无对应变量 → 手动替换能填的, 留下不能填的
        def repl(m):
            key = m.group(1)
            return str(vars_.get(key, m.group(0)))
        return re.sub(r"\{(\w+)\}", repl, body)


def _collect_template_vars(ctx: NodeContext) -> dict[str, Any]:
    """从 input artefact(商品数据)收模板变量 + 产品/风格参考图 URL(多图生图, 决策⑦B 扩展).
    图字段可选: 缺则降级为纯文本生图(向后兼容)."""
    src = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
    return {
        "product_name": src.get("product_name", ""),
        "category": src.get("category", ""),
        "country": src.get("country", ""),
        "geo": src.get("geo", ""),
        "product_type": src.get("product_type", ""),
        "product_image_url": src.get("product_image_url", ""),
        "style_image_url": src.get("style_image_url", ""),
        **(src.get("extra_vars") or {}),
    }


@register_handler
class ExtractInfoHandler(NodeHandler):
    """从商品数据提取生图要素(类目/卖点/目标市场). 纯逻辑, 天然幂等."""

    kind = "extract_info"

    async def run(self, ctx: NodeContext) -> NodeResult:
        src = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        info = {
            "product_name": src.get("product_name", "unknown"),
            "category": src.get("category", "general"),
            "country": src.get("country", "US"),
            "market": src.get("geo", "global"),
            # 透传多图 URL(多图生图: 产品图 + 风格参考图). 缺则空串, generate 按缺图降级.
            "product_image_url": src.get("product_image_url", ""),
            "style_image_url": src.get("style_image_url", ""),
        }
        return NodeResult(
            status="succeeded",
            out_artefact_kind="product_info",
            out_artefact_payload=info,
            node_snapshot=info,
        )


@register_handler
class ComplianceReviewHandler(NodeHandler):
    """合规审核(决策④⑤: 只检 prompt 文本; 决策⑧: 每次生成前检拼装后 prompt).
    带 prompt_code 的节点: 拿模板+商品变量拼实际 prompt → 过敏感词/正则.
    命中 → blocked(决策⑥不分级),回 generate 循环."""

    kind = "compliance_review"

    async def run(self, ctx: NodeContext) -> NodeResult:
        # 优先用 generate 已拼好的 prompt_actual(在 image artefact payload 里)
        prompt_actual = None
        image_art = None
        for art in ctx.in_artefacts:
            if art.get("kind") == "image":
                image_art = art
                payload = art.get("payload") or {}
                prompt_actual = payload.get("prompt_actual")
                if prompt_actual:
                    break
        # 没有现成 prompt_actual(image artefact 缺) → 现场拼兜底
        if not prompt_actual and ctx.prompt_variant:
            vars_ = _collect_template_vars(ctx)
            prompt_actual = _render_template(ctx.prompt_variant.get("body", ""), vars_)

        if not prompt_actual:
            return NodeResult(status="failed", error="无 prompt 文本可审核")

        hits = await check_text(prompt_actual)
        if hits:
            return NodeResult(
                status="blocked",
                gate_reason=f"合规拦截: {hits}",
                node_snapshot={"hits": hits, "prompt_len": len(prompt_actual)},
            )
        # 透传 generate 产的 image artefact 给下游 publish(合规不产新 artefact, 只放行)
        # 保留 shadow 标记(payload.shadow), 让 publish 跳过影子图不发布
        image_art = None
        for art in ctx.in_artefacts:
            if art.get("kind") == "image":
                image_art = art
                break
        return NodeResult(
            status="succeeded",
            out_artefact_kind="image" if image_art else None,
            out_artefact_url=image_art.get("url") if image_art else None,
            out_artefact_payload=image_art.get("payload") if image_art else None,
            node_snapshot={"checked_len": len(prompt_actual), "hits": 0, "passthrough": bool(image_art),
                          "shadow": bool(image_art and (image_art.get("payload") or {}).get("shadow"))},
        )


@register_handler
class GenerateImageHandler(NodeHandler):
    """调生图叶子. 读 ctx.prompt_variant 模板, 填变量拼实际 prompt(决策⑦B),
    产 prompt_actual artefact(给 compliance 审)+ image artefact(URL,决策③).
    幂等: checkpoint 存 image_url, 重跑不重复生成."""

    kind = "generate_image"

    async def run(self, ctx: NodeContext) -> NodeResult:
        # 幂等: 已生成
        if ctx.checkpoint_data.get("image_url"):
            is_shadow = ctx.checkpoint_data.get("shadow", False)
            return NodeResult(
                status="succeeded",
                out_artefact_kind="image",
                out_artefact_url=ctx.checkpoint_data["image_url"],
                out_artefact_payload={"prompt_actual": ctx.checkpoint_data.get("prompt_actual", ""),
                                      "variant_id": ctx.checkpoint_data.get("variant_id"),
                                      "shadow": is_shadow},
                checkpoint_data=ctx.checkpoint_data,
                node_snapshot={"image_url": ctx.checkpoint_data["image_url"], "from_checkpoint": True,
                              "shadow": is_shadow},
            )

        if not ctx.prompt_variant:
            return NodeResult(status="failed", error="无 prompt variant 绑定(灰度路由未配)")

        # D 影子模式: variant_role=shadow 时用 shadow variant, 无则 skipped(不跑影子)
        variant_role = ctx.leaf_config.get("variant_role", "main")
        if variant_role == "shadow":
            if not ctx.prompt_variant_shadow:
                return NodeResult(status="skipped", node_snapshot={"reason": "无 shadow variant, 影子节点跳过"})
            variant = ctx.prompt_variant_shadow
        else:
            variant = ctx.prompt_variant

        # 拼装实际 prompt(决策⑦B)
        vars_ = _collect_template_vars(ctx)
        prompt_actual = _render_template(variant["body"], vars_)

        leaf_ref = ctx.leaf_config.get("leaf_ref") or "imagegen_mock"
        # 多图生图: 产品图 + 风格参考图随 leaf payload 传(缺则不带, 走纯文本生图)
        leaf_payload: dict[str, Any] = {"prompt": prompt_actual, "seed": (ctx.attempt or 0) * 42}
        if vars_.get("product_image_url"):
            leaf_payload["product_image_url"] = vars_["product_image_url"]
        if vars_.get("style_image_url"):
            leaf_payload["style_image_url"] = vars_["style_image_url"]
        try:
            resp = await leaf_client.call(
                leaf_ref, ctx.leaf_config.get("action", "generate"),
                payload=leaf_payload,
                idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}:{ctx.attempt}",
            )
        except LeafCallError as e:
            return NodeResult(status="failed", error=str(e), checkpoint_data=ctx.checkpoint_data)

        image_url = resp.get("image_url", "mock://image/default")
        is_shadow = variant_role == "shadow"
        ckpt = {**ctx.checkpoint_data, "image_url": image_url, "prompt_actual": prompt_actual,
                "variant_id": variant["variant_id"], "shadow": is_shadow}
        return NodeResult(
            status="succeeded",
            out_artefact_kind="image",
            out_artefact_url=image_url,
            out_artefact_payload={"prompt_actual": prompt_actual, "variant_id": variant["variant_id"],
                                  "shadow": is_shadow},
            checkpoint_data=ckpt,
            node_snapshot={"image_url": image_url, "variant_id": variant["variant_id"],
                          "version": variant["version"], "shadow": is_shadow},
        )


@register_handler
class PublishHandler(NodeHandler):
    """回传平台/CDN 发布图. 幂等: checkpoint 存 'published'."""

    kind = "publish"

    async def run(self, ctx: NodeContext) -> NodeResult:
        if ctx.checkpoint_data.get("published"):
            return NodeResult(status="succeeded", node_snapshot={"from_checkpoint": True},
                             checkpoint_data=ctx.checkpoint_data)
        # 找输入的 image artefact(URL)
        image_url = None
        payload = None
        for art in ctx.in_artefacts:
            if art.get("kind") == "image":
                image_url = art.get("url") or (art.get("payload") or {}).get("image_url")
                payload = art.get("payload") or {}
                break
        if not image_url:
            return NodeResult(status="failed", error="无图 URL 可发布")
        # D 影子模式: shadow artefact 不发布(只离线记录)
        if payload and payload.get("shadow"):
            return NodeResult(status="skipped", node_snapshot={"reason": "影子图不发布, 离线记录用"},
                             checkpoint_data={**ctx.checkpoint_data, "shadow_skipped": True})
        leaf_ref = ctx.leaf_config.get("leaf_ref", "shopify_api")
        try:
            await leaf_client.call(
                leaf_ref, "upload_media",
                payload={"image_url": image_url},
                idempotency_key=f"{ctx.job_id}:{ctx.node_instance.id}:{ctx.attempt}",
            )
        except LeafCallError as e:
            return NodeResult(status="failed", error=str(e), checkpoint_data=ctx.checkpoint_data)
        return NodeResult(
            status="succeeded",
            node_snapshot={"published_url": image_url},
            checkpoint_data={**ctx.checkpoint_data, "published": True},
        )


__all__ = [
    "ExtractInfoHandler", "ComplianceReviewHandler",
    "GenerateImageHandler", "PublishHandler",
]
