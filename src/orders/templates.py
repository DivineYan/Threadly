"""Order snapshot ingestion workflow template."""

from __future__ import annotations

ORDER_INGESTION_V1 = {
    "code": "order_ingestion_v1",
    "business": "orders",
    "version": 1,
    "is_active": True,
    "nodes": [
        {
            "node_id": "load_snapshot",
            "kind": "order_snapshot_input",
            "leaf_config": {},
            "retry": 0,
            "timeout_ms": 30000,
            "failure_policy": {"type": "abort"},
        },
    ],
    "edges": [],
}


async def seed_template() -> None:
    """Insert the template once for local initialization and tests."""
    from src.database.models import WorkflowTemplate

    existing = await WorkflowTemplate.aio_get_or_none(
        WorkflowTemplate.code == ORDER_INGESTION_V1["code"]
    )
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=ORDER_INGESTION_V1["code"],
            business=ORDER_INGESTION_V1["business"],
            version=ORDER_INGESTION_V1["version"],
            nodes=ORDER_INGESTION_V1["nodes"],
            edges=ORDER_INGESTION_V1["edges"],
            is_active=True,
            created_by="system",
        )


__all__ = ["ORDER_INGESTION_V1", "seed_template"]
