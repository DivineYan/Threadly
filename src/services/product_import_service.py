"""把运营上传的产品清单规范化成实验可消费的产品素材。"""

from __future__ import annotations

import base64
import csv
import io
from dataclasses import dataclass
from pathlib import Path


class ProductImportError(ValueError):
    """导入文件或行数据不符合产品契约。"""


@dataclass(frozen=True)
class ImportedProduct:
    sku: str
    name: str
    category: str | None
    market: str | None
    source_image_data_url: str | None


def parse_product_import(filename: str, raw: bytes) -> list[ImportedProduct]:
    """解析产品清单；所有图片在该边界统一为 data URL。"""
    suffix = Path(filename).suffix.lower()
    if suffix == ".xlsx":
        return _parse_workbook(raw)
    if suffix != ".csv":
        raise ProductImportError("仅支持 CSV 或 Excel (.xlsx) 导入")
    try:
        rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
    except UnicodeDecodeError as error:
        raise ProductImportError("CSV 必须使用 UTF-8 编码") from error
    if not rows:
        raise ProductImportError("CSV 没有产品数据")

    imported: list[ImportedProduct] = []
    skus: set[str] = set()
    for row_number, row in enumerate(rows, start=2):
        sku = (row.get("sku") or "").strip()
        if not sku:
            raise ProductImportError(f"第 {row_number} 行缺少 SKU")
        if sku in skus:
            raise ProductImportError(f"第 {row_number} 行 SKU 重复: {sku}")
        skus.add(sku)
        image = (row.get("source_image_base64") or "").strip() or None
        if image:
            _validate_data_url(image, row_number)
        imported.append(ImportedProduct(
            sku=sku,
            name=(row.get("name") or sku).strip(),
            category=(row.get("category") or "").strip() or None,
            market=(row.get("market") or "").strip() or None,
            source_image_data_url=image,
        ))
    return imported


def _parse_workbook(raw: bytes) -> list[ImportedProduct]:
    from openpyxl import load_workbook

    workbook = load_workbook(io.BytesIO(raw), read_only=False, data_only=True)
    sheet = workbook.active
    headers = {
        str(cell.value).strip(): cell.column
        for cell in sheet[1]
        if cell.value is not None
    }
    if "sku" not in headers:
        raise ProductImportError("Excel 第一行必须包含 sku 列")
    images_by_row: dict[int, str] = {}
    for image in sheet._images:
        row = image.anchor._from.row + 1
        image_bytes = image._data()
        if len(image_bytes) > 10 * 1024 * 1024:
            raise ProductImportError(f"第 {row} 行图片超过 10MB 限制")
        extension = (getattr(image, "format", None) or "png").lower()
        mime = {"jpg": "image/jpeg", "jpeg": "image/jpeg", "png": "image/png", "webp": "image/webp"}.get(extension)
        if not mime:
            raise ProductImportError(f"第 {row} 行图片格式不支持")
        images_by_row[row] = f"data:{mime};base64,{base64.b64encode(image_bytes).decode('ascii')}"

    rows: list[ImportedProduct] = []
    skus: set[str] = set()
    for row_number, values in enumerate(sheet.iter_rows(min_row=2, values_only=True), start=2):
        row = {name: values[index - 1] if index <= len(values) else None for name, index in headers.items()}
        sku = str(row.get("sku") or "").strip()
        if not sku:
            raise ProductImportError(f"第 {row_number} 行缺少 SKU")
        if sku in skus:
            raise ProductImportError(f"第 {row_number} 行 SKU 重复: {sku}")
        skus.add(sku)
        rows.append(ImportedProduct(
            sku=sku,
            name=str(row.get("name") or sku).strip(),
            category=str(row.get("category") or "").strip() or None,
            market=str(row.get("market") or "").strip() or None,
            source_image_data_url=images_by_row.get(row_number),
        ))
    if not rows:
        raise ProductImportError("Excel 没有产品数据")
    return rows


def _validate_data_url(value: str, row_number: int) -> None:
    prefix, separator, encoded = value.partition(",")
    if not separator or not prefix.startswith("data:image/") or ";base64" not in prefix:
        raise ProductImportError(f"第 {row_number} 行图片必须是 image data URL")
    try:
        base64.b64decode(encoded, validate=True)
    except ValueError as error:
        raise ProductImportError(f"第 {row_number} 行图片 Base64 无效") from error


__all__ = ["ImportedProduct", "ProductImportError", "parse_product_import"]
