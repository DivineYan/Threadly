import pytest
from io import BytesIO

from openpyxl import Workbook
from openpyxl.drawing.image import Image
from PIL import Image as PillowImage

from src.services.product_import_service import ProductImportError, parse_product_import


def test_csv_import_normalises_a_data_url_to_product_image():
    raw = (
        b"sku,name,category,market,source_image_base64\n"
        b'SKU-1,Hat,fashion,US,"data:image/png;base64,AA=="\n'
    )

    rows = parse_product_import("catalog.csv", raw)

    assert rows[0].sku == "SKU-1"
    assert rows[0].source_image_data_url == "data:image/png;base64,AA=="


def test_csv_import_rejects_missing_sku():
    raw = b"sku,name\n,Hat\n"

    with pytest.raises(ProductImportError, match="第 2 行缺少 SKU"):
        parse_product_import("catalog.csv", raw)


def test_workbook_import_maps_embedded_image_to_its_sku_row():
    workbook = Workbook()
    sheet = workbook.active
    sheet.append(["sku", "name", "category", "market"])
    sheet.append(["SKU-1", "Hat", "fashion", "US"])
    image_bytes = BytesIO()
    PillowImage.new("RGB", (1, 1), "red").save(image_bytes, format="PNG")
    sheet.add_image(Image(BytesIO(image_bytes.getvalue())), "E2")
    raw = BytesIO()
    workbook.save(raw)

    rows = parse_product_import("catalog.xlsx", raw.getvalue())

    assert rows[0].sku == "SKU-1"
    assert rows[0].source_image_data_url.startswith("data:image/png;base64,")
