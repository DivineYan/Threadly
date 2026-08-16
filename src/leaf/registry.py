"""LeafRegistration 读写(给运营 API 和 handler 用)."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional, Sequence

from src.database.models import LeafRegistration


async def get_leaf(code: str) -> Optional[LeafRegistration]:
    return await LeafRegistration.aio_get_or_none(LeafRegistration.code == code)


async def list_leaves(*, enabled: Optional[bool] = None) -> Sequence[LeafRegistration]:
    q = LeafRegistration.select()
    if enabled is not None:
        q = q.where(LeafRegistration.enabled == enabled)
    return await q.aio_execute()


async def create_leaf(**fields) -> LeafRegistration:
    return await LeafRegistration.aio_create(**fields)


async def update_leaf(code: str, data: dict) -> int:
    data = {**data, "updated_at": datetime.now(timezone.utc).replace(tzinfo=None)}
    return await LeafRegistration.update(**data).where(LeafRegistration.code == code).aio_execute()


async def reset_circuit(code: str) -> int:
    """手动重置熔断(运营介入)."""
    return await LeafRegistration.update(
        circuit_state="closed", failure_count=0, circuit_opened_at=None,
    ).where(LeafRegistration.code == code).aio_execute()


__all__ = ["get_leaf", "list_leaves", "create_leaf", "update_leaf", "reset_circuit"]
