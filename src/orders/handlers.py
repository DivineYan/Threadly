"""Handlers for the order snapshot batch workflow."""

from __future__ import annotations

from src.engine import dao
from src.engine.node_handler import NodeContext, NodeHandler, NodeResult, register_handler


@register_handler
class OrderSnapshotInputHandler(NodeHandler):
    """Load the exact active snapshot referenced by the Job input."""

    kind = "order_snapshot_input"

    async def run(self, ctx: NodeContext) -> NodeResult:
        payload = ctx.in_artefacts[0].get("payload") if ctx.in_artefacts else None
        if not isinstance(payload, dict):
            return NodeResult(status="failed", error="order snapshot input payload is required")

        required = ("snapshot_id", "platform", "shop_id", "batch_id")
        missing = [name for name in required if not payload.get(name)]
        if missing:
            return NodeResult(
                status="failed",
                error=f"order snapshot input missing: {', '.join(missing)}",
            )

        snapshot = await dao.get_active_order_snapshot(payload["platform"], payload["shop_id"])
        if snapshot is None or snapshot.id != payload["snapshot_id"]:
            return NodeResult(
                status="failed",
                error=f"snapshot {payload['snapshot_id']} is not the active ready snapshot",
            )
        if snapshot.batch_id != payload["batch_id"]:
            return NodeResult(status="failed", error="snapshot batch does not match Job input")

        lines = await dao.read_order_snapshot_lines(snapshot.id)
        if len(lines) != snapshot.received_count or snapshot.received_count != snapshot.expected_count:
            return NodeResult(status="failed", error="snapshot row count is incomplete")
        if payload.get("row_count") is not None and payload["row_count"] != snapshot.received_count:
            return NodeResult(status="failed", error="snapshot row count does not match Job input")
        if payload.get("checksum") is not None and payload["checksum"] != snapshot.actual_checksum:
            return NodeResult(status="failed", error="snapshot checksum does not match Job input")

        result = {
            "snapshot_id": snapshot.id,
            "platform": snapshot.platform,
            "shop_id": snapshot.shop_id,
            "batch_id": snapshot.batch_id,
            "row_count": snapshot.received_count,
            "checksum": snapshot.actual_checksum,
            "orders": lines,
        }
        return NodeResult(
            status="succeeded",
            out_artefact_kind="order_snapshot",
            out_artefact_payload=result,
            node_snapshot={
                "snapshot_id": snapshot.id,
                "row_count": snapshot.received_count,
                "checksum": snapshot.actual_checksum,
            },
        )


__all__ = ["OrderSnapshotInputHandler"]
