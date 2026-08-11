"""M1 初始化脚本: 灌模板 + 注册 mock 叶子.

跑法: .venv/Scripts/python -m scripts.init_m1
前提: 迁移已跑(库表已建).
"""

from __future__ import annotations

import asyncio
import sys

# Windows 上 aiopg 需要 SelectorEventLoop(ProactorEventLoop 不支持 add_reader)
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from loguru import logger as log

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import LeafRegistration, WorkflowTemplate
from src.fulfillment.templates import FULFILLMENT_V1


async def seed_template() -> None:
    existing = await WorkflowTemplate.aio_get_or_none(
        WorkflowTemplate.code == FULFILLMENT_V1["code"]
    )
    if existing is not None:
        log.info("模板 {} 已存在, 跳过", FULFILLMENT_V1["code"])
        return
    await WorkflowTemplate.aio_create(
        code=FULFILLMENT_V1["code"],
        business=FULFILLMENT_V1["business"],
        version=FULFILLMENT_V1["version"],
        nodes=FULFILLMENT_V1["nodes"],
        edges=FULFILLMENT_V1["edges"],
        is_active=True,
        created_by="system",
    )
    log.info("模板 {} 已灌入", FULFILLMENT_V1["code"])


LEAVES = [
    {"code": "shopify_api", "kind": "platform", "base_url": "http://localhost:9", "timeout_ms": 20000, "retry": 0},
    {"code": "inventory_api", "kind": "platform", "base_url": "http://localhost:9", "timeout_ms": 15000, "retry": 0},
    {"code": "logistics_4px", "kind": "logistics", "base_url": "http://localhost:9", "timeout_ms": 30000, "retry": 0,
     "fallback_leaf_code": "logistics_yunexpress"},
    {"code": "logistics_yunexpress", "kind": "logistics", "base_url": "http://localhost:9", "timeout_ms": 30000, "retry": 0},
]


async def seed_leaves() -> None:
    for lf in LEAVES:
        existing = await LeafRegistration.aio_get_or_none(LeafRegistration.code == lf["code"])
        if existing is not None:
            log.info("叶子 {} 已存在, 跳过", lf["code"])
            continue
        await LeafRegistration.aio_create(
            code=lf["code"], kind=lf["kind"], base_url=lf["base_url"],
            enabled=True, circuit_state="closed", failure_count=0,
            timeout_ms=lf["timeout_ms"], retry=lf["retry"],
            fallback_leaf_code=lf.get("fallback_leaf_code"),
        )
        log.info("叶子 {} 已注册", lf["code"])


async def main() -> None:
    settings = get_settings()
    init_database(settings)
    await seed_template()
    await seed_leaves()
    log.info("M1 初始化完成. base_url 用 localhost:9(故意不通, 触发熔断/重试用)")
    await close_database()


if __name__ == "__main__":
    asyncio.run(main())
