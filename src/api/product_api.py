"""产品素材库：导入后供 Prompt 实验冻结选品。"""

from __future__ import annotations

from fastapi import APIRouter, File, HTTPException, Query, UploadFile

from src.database.models import Product, ProductImport
from src.services.product_import_service import ProductImportError, parse_product_import
from src.utils import generate_id

router = APIRouter(prefix="/api/v1/products", tags=["Product"])


def _product_dict(product: Product) -> dict:
    return {
        "id": product.id,
        "import_id": product.import_id,
        "sku": product.sku,
        "name": product.name,
        "category": product.category,
        "market": product.market,
        "source_image_data_url": product.source_image_data_url,
        "is_active": product.is_active,
    }


@router.post("/import")
async def import_products(file: UploadFile = File(...)) -> dict:
    raw = await file.read()
    if not raw:
        raise HTTPException(400, "导入文件为空")
    try:
        rows = parse_product_import(file.filename or "catalog", raw)
    except ProductImportError as error:
        raise HTTPException(400, str(error)) from error

    import_id = generate_id("pim_")
    await ProductImport.aio_create(
        id=import_id, filename=file.filename or "catalog", imported_count=len(rows), rejected_rows=[],
    )
    products = []
    for row in rows:
        existing = await Product.aio_get_or_none(Product.sku == row.sku)
        fields = {
            "import_id": import_id, "name": row.name, "category": row.category,
            "market": row.market, "source_image_data_url": row.source_image_data_url, "is_active": True,
        }
        if existing:
            await Product.update(**fields).where(Product.id == existing.id).aio_execute()
            products.append(await Product.aio_get(Product.id == existing.id))
        else:
            products.append(await Product.aio_create(id=generate_id("prd_"), sku=row.sku, **fields))
    return {"import_id": import_id, "imported_count": len(products), "products": [_product_dict(p) for p in products]}


@router.get("")
async def list_products(import_id: str | None = Query(None)) -> dict:
    query = Product.select().where(Product.is_active == True)  # noqa: E712
    if import_id:
        query = query.where(Product.import_id == import_id)
    rows = await query.order_by(Product.created_at.desc()).aio_execute()
    return {"products": [_product_dict(row) for row in rows], "count": len(rows)}

