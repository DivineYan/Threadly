"""假 Shopify 评论 adapter(模拟接 Shopify, 真落库 comments 表).

起: python adapters/shopee_review_adapter.py  (端口 8100)
行为:
  POST /fetch  body={"range":{...可选}}  → 造一批假"Shopify 评论" → 落 comments 表
    → 返回 cogniflow 统一格式 {reviews:[{id,text,rating,content_type,...}]}
  落库后返回: adapter 补 content_type="review"(它知道自己是评论源).
  幂等: 按 (source, external_id) 去重, 已存在不重复插.
密钥走 env(模拟): 读 SHOPIFY_API_KEY(本 mock 不真用, 只验"密钥在 env"的约定).

这模拟"开发者写好 adapter, 密钥配 env, cogniflow 调它"的真实接入形态.
真接时把造数据换成真调 Shopify Product Review API, 其余不变.
"""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone
from typing import Any

# Windows aiopg 需 SelectorEventLoop
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from loguru import logger as log

# 复用 cogniflow 的 DB 连接 + models(独立进程, 同库同模型)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import Comment

settings = get_settings()
app = FastAPI(title="Shopify Review Adapter (mock)")


# 假"Shopify 评论"语料(模拟 Shopify Product Review API 返回; 真接时换真调用)
MOCK_REVIEWS = [
    {"external_id": "shp_1", "text": "物流太慢了，等了两周", "rating": 2, "product_ref": "SKU-1001", "verified": True},
    {"external_id": "shp_2", "text": "包装破了，商品损坏", "rating": 1, "product_ref": "SKU-1001", "verified": True},
    {"external_id": "shp_3", "text": "价格偏贵，性价比一般", "rating": 3, "product_ref": "SKU-1002", "verified": False},
    {"external_id": "shp_4", "text": "客服回复慢，态度一般", "rating": 2, "product_ref": "SKU-1003", "verified": True},
    {"external_id": "shp_5", "text": "shipping delayed, took 3 weeks", "rating": 1, "product_ref": "SKU-1001", "verified": True},
    {"external_id": "shp_6", "text": "product broken on arrival", "rating": 1, "product_ref": "SKU-1002", "verified": True},
    {"external_id": "shp_7", "text": "good product, fast delivery", "rating": 5, "product_ref": "SKU-1004", "verified": True},
    {"external_id": "shp_8", "text": "质量不错但物流慢", "rating": 3, "product_ref": "SKU-1005", "verified": True},
    {"external_id": "shp_9", "text": "太贵了不值这个价", "rating": 2, "product_ref": "SKU-1002", "verified": False},
    {"external_id": "shp_10", "text": "delivery was quick, happy", "rating": 5, "product_ref": "SKU-1004", "verified": True},
]

SOURCE = "shopee_review"  # adapter 叶子 code(注册到 LeafRegistration)


class FetchReq(BaseModel):
    range: dict[str, Any] | None = None  # 模拟区间; mock 忽略


@app.on_event("startup")
async def _startup() -> None:
    init_database(settings)
    log.info("Shopify review adapter (mock) on :8100")


@app.on_event("shutdown")
async def _shutdown() -> None:
    await close_database()


@app.post("/fetch")
async def fetch(_req: FetchReq) -> dict:
    """模拟拉 Shopify 评论 → 落 comments → 返回统一格式(带 content_type)."""
    # 验"密钥在 env"约定(真接时 _build_headers 会用它; 这里只检查存在)
    if not os.getenv("SHOPIFY_API_KEY"):
        log.warning("SHOPIFY_API_KEY 未配 env(本 mock 不阻断, 仅提醒)")

    now = datetime.now(timezone.utc)
    inserted: list[dict] = []
    for r in MOCK_REVIEWS:
        # 幂等: 按 (source, external_id) 去重
        existing = await Comment.aio_get_or_none(
            (Comment.source == SOURCE) & (Comment.external_id == r["external_id"])
        )
        if existing is None:
            await Comment.aio_create(
                source=SOURCE,
                external_id=r["external_id"],
                content_type="review",  # adapter 补业务类型
                product_ref=r["product_ref"],
                text=r["text"],
                rating=r["rating"],
                is_verified=r.get("verified", False),
                raw=r,
                fetched_at=now,
            )
        # 统一格式(不管新插还是已有, 都返回; cogniflow 拿去分析)
        inserted.append({
            "id": f"{SOURCE}:{r['external_id']}",
            "text": r["text"],
            "rating": r["rating"],
            "content_type": "review",
            "product_ref": r["product_ref"],
            "verified": r.get("verified", False),
        })
    log.info("Shopify review adapter: 返回 {} 条评论(落库 comments)", len(inserted))
    return {"reviews": inserted, "source": SOURCE, "count": len(inserted)}


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "source": SOURCE}


def main() -> None:
    config = uvicorn.Config(app, host="127.0.0.1", port=8100)
    server = uvicorn.Server(config)
    asyncio.run(server.serve())


if __name__ == "__main__":
    main()
