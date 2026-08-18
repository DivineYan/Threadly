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
from src.database.models import LeafRegistration, Prompt, PromptVariant, SensitiveKeyword, WorkflowTemplate
from src.fulfillment.templates import FULFILLMENT_V1
from src.imagegen.templates import IMAGE_GEN_V1
from src.analysis.templates import ANALYSIS_V1
from src.orders.templates import seed_template as seed_order_ingestion_template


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
    {"code": "imagegen_mock", "kind": "imagegen", "base_url": "http://localhost:9", "timeout_ms": 60000, "retry": 0},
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


async def seed_imagegen() -> None:
    """灌生图模板 + prompt v1(full)+v2(canary 5%) + 基础敏感词."""
    # 生图模板
    existing = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == IMAGE_GEN_V1["code"])
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=IMAGE_GEN_V1["code"], business=IMAGE_GEN_V1["business"],
            version=IMAGE_GEN_V1["version"], nodes=IMAGE_GEN_V1["nodes"],
            edges=IMAGE_GEN_V1["edges"], is_active=True, created_by="system",
        )
        log.info("生图模板 {} 已灌入", IMAGE_GEN_V1["code"])

    # prompt: 正向 product_image_main, v1 full + v2 canary 5%
    prompt = await Prompt.aio_get_or_none(Prompt.code == "product_image_main")
    if prompt is None:
        prompt = await Prompt.aio_create(
            id="pmt_img_main_1", code="product_image_main", name="商品主图正向",
            kind="image_positive", created_by="system", country="US", is_active=True,
        )
    v1 = await PromptVariant.aio_get_or_none(PromptVariant.prompt_id == prompt.id, PromptVariant.version == "v1")
    if v1 is None:
        v1 = await PromptVariant.aio_create(
            id="pv_img_v1", prompt_id=prompt.id, version="v1",
            body="product photo of {product_name}, {category} category, clean background, studio lighting, commercial",
            description="初版全量", rollout_status="full", rollout_percent=100,
        )
        await Prompt.update(current_variant_id=v1.id).where(Prompt.id == prompt.id).aio_execute()
        log.info("prompt v1(full) 已灌入")
    v2 = await PromptVariant.aio_get_or_none(PromptVariant.prompt_id == prompt.id, PromptVariant.version == "v2")
    if v2 is None:
        await PromptVariant.aio_create(
            id="pv_img_v2", prompt_id=prompt.id, version="v2",
            body="premium product photo of {product_name}, {category}, soft shadow, 4K detail, lifestyle setting",
            description="灰度版: 更精细描述", rollout_status="canary", rollout_percent=5,
        )
        log.info("prompt v2(canary 5%) 已灌入")

    # 基础敏感词(验合规拦截)
    kws = [("AirPods", "brand_unauthorized", 2), ("治愈", "medical_claim", 2),
           ("最佳", "ad_law", 2), ("sexy", "inappropriate", 2)]
    for word, cat, lvl in kws:
        exists = await SensitiveKeyword.aio_get_or_none(SensitiveKeyword.word == word)
        if exists is None:
            await SensitiveKeyword.aio_create(
                word=word, word_normalized=word.lower(), category=cat, level=lvl, is_active=True,
            )
    log.info("基础敏感词已灌入")


async def seed_analysis() -> None:
    """灌分析模板 + 口径 prompt(review_attribution v1 full + v2 full 便于对比)."""
    existing = await WorkflowTemplate.aio_get_or_none(WorkflowTemplate.code == ANALYSIS_V1["code"])
    if existing is None:
        await WorkflowTemplate.aio_create(
            code=ANALYSIS_V1["code"], business=ANALYSIS_V1["business"],
            version=ANALYSIS_V1["version"], nodes=ANALYSIS_V1["nodes"],
            edges=ANALYSIS_V1["edges"], is_active=True, created_by="system",
        )
        log.info("分析模板 {} 已灌入", ANALYSIS_V1["code"])

    # 口径 prompt: review_attribution, v1 + v2 两版(都 full, 对比用)
    prompt = await Prompt.aio_get_or_none(Prompt.code == "review_attribution")
    if prompt is None:
        prompt = await Prompt.aio_create(
            id="pmt_attr_1", code="review_attribution", name="差评归因口径",
            kind="analysis_attribution", created_by="system", is_active=True,
        )
    v1 = await PromptVariant.aio_get_or_none(PromptVariant.prompt_id == prompt.id, PromptVariant.version == "v1")
    if v1 is None:
        v1 = await PromptVariant.aio_create(
            id="pv_attr_v1", prompt_id=prompt.id, version="v1",
            body="分析以下评论的差评主因, 归类为物流/质量/价格/服务之一. 侧重物流时效.",
            description="初版口径: 侧重物流", rollout_status="full", rollout_percent=100,
        )
        await Prompt.update(current_variant_id=v1.id).where(Prompt.id == prompt.id).aio_execute()
        log.info("分析口径 v1(full) 已灌入")
    v2 = await PromptVariant.aio_get_or_none(PromptVariant.prompt_id == prompt.id, PromptVariant.version == "v2")
    if v2 is None:
        await PromptVariant.aio_create(
            id="pv_attr_v2", prompt_id=prompt.id, version="v2",
            body="分析以下评论的差评主因, 归类为物流/质量/价格/服务之一. 侧重产品质量缺陷.",
            description="新版口径: 侧重质量", rollout_status="full", rollout_percent=100,
        )
        log.info("分析口径 v2(full) 已灌入(对比用)")

    # llm_analyze mock 叶子
    existing_leaf = await LeafRegistration.aio_get_or_none(LeafRegistration.code == "llm_analyze")
    if existing_leaf is None:
        await LeafRegistration.aio_create(
            code="llm_analyze", kind="llm", base_url="http://localhost:9",
            enabled=True, circuit_state="closed", failure_count=0,
            timeout_ms=60000, retry=0,
        )
        log.info("llm_analyze mock 叶子已注册")


async def main() -> None:
    settings = get_settings()
    init_database(settings)
    await seed_template()
    await seed_leaves()
    await seed_imagegen()
    await seed_analysis()
    await seed_order_ingestion_template()
    log.info("M3 初始化完成. LEAF_MOCK=true 跑分析管线.")
    await close_database()


if __name__ == "__main__":
    asyncio.run(main())
