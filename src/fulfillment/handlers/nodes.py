"""履约 DAG 的 6 个节点 handler(M1 业务实现).

幂等方案(②): 有副作用的节点(logistics/echoback/split)先查 ctx.checkpoint_data,
有已完成结果直接返回 succeeded; 调叶子带 idempotency_key=f"{job_id}:{ni_id}:{attempt}".
纯读/纯算的(sync/compliance/reconcile)天然幂等, 无副作用.
M1 叶子调用用 leaf_client, 真叶子 API 未接时 mock 返回(便于联调).
"""

from __future__ import annotations

from typing import Any

from loguru import logger as log

from src.engine.node_handler import NodeContext, NodeResult, NodeHandler, register_handler
from src.leaf.client import LeafCallError, leaf_client


def _idem_key(ctx: NodeContext) -> str:
    """叶子幂等键: 同一节点同一次重试不变, 叶子侧据此防重复副作用."""
    return f"{ctx.job_id}:{ctx.node_instance.id}:{ctx.attempt}"


@register_handler
class SyncHandler(NodeHandler):
    """拉平台订单详情(M1 mock: 真实接 Shopify 在 leaf_config.leaf_ref=shopify_api)."""

    kind = "sync"

    async def run(self, ctx: NodeContext) -> NodeResult:
        # 天然幂等(读). input_artefact 里已有 webhook 原始订单
        order = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        # 调叶子拉详细(可选; M1 直接用 input)
        snapshot = {"order_id": order.get("order_id"), "platform": order.get("platform")}
        return NodeResult(
            status="succeeded",
            out_artefact_kind="order_snapshot",
            out_artefact_payload=order,
            node_snapshot=snapshot,
        )


@register_handler
class ComplianceHandler(NodeHandler):
    """合规风控(纯内部 ABAC 规则, 无叶子). M1 简化判定.
    M2 接 policy_service 真规则引擎(目的国/类目/金额 → 放行/补税/拦截/gate)."""

    kind = "compliance"

    async def run(self, ctx: NodeContext) -> NodeResult:
        order = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        amount = float(order.get("amount", 0))
        country = order.get("country", "US")
        # M1 简规则: 大额(>10000) 或 特定国 → gate
        if amount > 10000:
            return NodeResult(status="blocked", gate_reason=f"大额订单({amount})需人工审核")
        # 幂等无副作用, 直接 result
        result = "pass" if country in ("US", "GB", "DE") else "review"
        return NodeResult(
            status="succeeded",
            node_snapshot={"compliance_result": result, "amount": amount, "country": country},
            checkpoint_data={"compliance_result": result},
        )


@register_handler
class SplitHandler(NodeHandler):
    """多仓拆单(副作用: 库存锁定). 幂等: checkpoint 存 lock_id, 重跑先验锁."""

    kind = "split"

    async def run(self, ctx: NodeContext) -> NodeResult:
        # 幂等: 已拆过?
        if ctx.checkpoint_data.get("split_done"):
            return NodeResult(
                status="succeeded",
                out_artefact_kind="split_result",
                out_artefact_payload=ctx.checkpoint_data["split_result"],
                node_snapshot={"from_checkpoint": True},
            )
        order = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        # M1 简化: 单仓不拆, 直接产 split_result
        split = {"sub_orders": [{**order, "warehouse": "wh_1"}], "lock_id": f"lk_{order.get('order_id')}"}
        return NodeResult(
            status="succeeded",
            out_artefact_kind="split_result",
            out_artefact_payload=split,
            checkpoint_data={"split_done": True, "split_result": split, "lock_id": split["lock_id"]},
            node_snapshot={"warehouse": "wh_1", "sub_count": 1},
        )


@register_handler
class LogisticsHandler(NodeHandler):
    """物流下单(高危副作用!). 幂等: checkpoint 存 waybill_no; 叶子带 idempotency_key.
    失败由 failure_policy(fallback/max_iter)在 runner 层重试, handler 只报失败."""

    kind = "logistics"

    async def run(self, ctx: NodeContext) -> NodeResult:
        # 幂等: 已下过运单?
        if ctx.checkpoint_data.get("waybill_no"):
            return NodeResult(
                status="succeeded",
                out_artefact_kind="waybill",
                out_artefact_payload={"waybill_no": ctx.checkpoint_data["waybill_no"]},
                checkpoint_data=ctx.checkpoint_data,
                node_snapshot={"waybill_no": ctx.checkpoint_data["waybill_no"], "from_checkpoint": True},
            )
        split = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        leaf_ref = ctx.leaf_config.get("leaf_ref") or ctx.node_instance.leaf_ref
        try:
            resp = await leaf_client.call(
                leaf_ref, ctx.leaf_config.get("action", "create_waybill"),
                payload={"sub_orders": split.get("sub_orders", [])},
                idempotency_key=_idem_key(ctx),
            )
        except LeafCallError as e:
            return NodeResult(status="failed", error=str(e),
                              checkpoint_data=ctx.checkpoint_data)
        waybill_no = resp.get("waybill_no", "MOCK_WB_0001")
        ckpt = {**ctx.checkpoint_data, "waybill_no": waybill_no, "request_id": resp.get("request_id")}
        return NodeResult(
            status="succeeded",
            out_artefact_kind="waybill",
            out_artefact_payload={"waybill_no": waybill_no},
            checkpoint_data=ckpt,
            node_snapshot={"carrier": leaf_ref, "waybill_no": waybill_no},
        )


@register_handler
class EchobackHandler(NodeHandler):
    """回传追踪号到平台(副作用). 幂等: checkpoint 存 echoed; 平台幂等头."""

    kind = "echoback"

    async def run(self, ctx: NodeContext) -> NodeResult:
        if ctx.checkpoint_data.get("echoed"):
            return NodeResult(status="succeeded", node_snapshot={"from_checkpoint": True},
                              checkpoint_data=ctx.checkpoint_data)
        # input: waybill artefact
        waybill = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        leaf_ref = ctx.leaf_config.get("leaf_ref", "shopify_api")
        try:
            await leaf_client.call(
                leaf_ref, "update_tracking",
                payload={"waybill_no": waybill.get("waybill_no")},
                idempotency_key=_idem_key(ctx),
            )
        except LeafCallError as e:
            return NodeResult(status="failed", error=str(e), checkpoint_data=ctx.checkpoint_data)
        return NodeResult(
            status="succeeded",
            node_snapshot={"tracked": waybill.get("waybill_no")},
            checkpoint_data={**ctx.checkpoint_data, "echoed": True},
        )


@register_handler
class ReconcileHandler(NodeHandler):
    """对账(读为主, 天然幂能). M1 简化: 查状态一致性."""

    kind = "reconcile"

    async def run(self, ctx: NodeContext) -> NodeResult:
        waybill = ctx.in_artefacts[0]["payload"] if ctx.in_artefacts else {}
        # M1: 不真查, 仅产对账记录
        diff = {"waybill_no": waybill.get("waybill_no"), "consistent": True}
        return NodeResult(
            status="succeeded",
            out_artefact_kind="reconcile_diff",
            out_artefact_payload=diff,
            node_snapshot=diff,
        )


__all__ = [
    "SyncHandler", "ComplianceHandler", "SplitHandler",
    "LogisticsHandler", "EchobackHandler", "ReconcileHandler",
]
