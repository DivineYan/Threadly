import asyncio
from types import SimpleNamespace

from src.orders.handlers import OrderSnapshotInputHandler
from src.orders.templates import ORDER_INGESTION_V1


def _context(payload):
    return SimpleNamespace(
        in_artefacts=[{"payload": payload}],
    )


def _snapshot():
    return SimpleNamespace(
        id="snapshot-1",
        platform="shopify",
        shop_id="shop-1",
        batch_id="batch-1",
        expected_count=2,
        received_count=2,
        actual_checksum="abc123",
        status="TRIGGERED",
    )


def test_order_ingestion_template_has_snapshot_input_node():
    assert ORDER_INGESTION_V1["code"] == "order_ingestion_v1"
    assert ORDER_INGESTION_V1["nodes"] == [
        {
            "node_id": "load_snapshot",
            "kind": "order_snapshot_input",
            "leaf_config": {},
            "retry": 0,
            "timeout_ms": 30000,
            "failure_policy": {"type": "abort"},
        }
    ]


def test_snapshot_input_loads_only_the_referenced_active_snapshot(monkeypatch):
    async def scenario():
        async def get_active(platform, shop_id):
            assert (platform, shop_id) == ("shopify", "shop-1")
            return _snapshot()

        async def read_lines(snapshot_id):
            assert snapshot_id == "snapshot-1"
            return [
                {"line_no": 1, "order_id": "order-1", "payload": {"sku": "a"}},
                {"line_no": 2, "order_id": "order-2", "payload": {"sku": "b"}},
            ]

        monkeypatch.setattr("src.orders.handlers.dao.get_active_order_snapshot", get_active)
        monkeypatch.setattr("src.orders.handlers.dao.read_order_snapshot_lines", read_lines)
        result = await OrderSnapshotInputHandler().run(
            _context(
                {
                    "snapshot_id": "snapshot-1",
                    "platform": "shopify",
                    "shop_id": "shop-1",
                    "batch_id": "batch-1",
                    "row_count": 2,
                    "checksum": "abc123",
                }
            )
        )

        assert result.status == "succeeded"
        assert result.out_artefact_payload["snapshot_id"] == "snapshot-1"
        assert len(result.out_artefact_payload["orders"]) == 2

    asyncio.run(scenario())


def test_snapshot_input_rejects_non_active_snapshot(monkeypatch):
    async def scenario():
        async def get_active(platform, shop_id):  # noqa: ARG001
            return None

        async def fail_read(snapshot_id):  # noqa: ARG001
            raise AssertionError("invalid snapshots must not load their lines")

        monkeypatch.setattr("src.orders.handlers.dao.get_active_order_snapshot", get_active)
        monkeypatch.setattr("src.orders.handlers.dao.read_order_snapshot_lines", fail_read)
        result = await OrderSnapshotInputHandler().run(
            _context(
                {
                    "snapshot_id": "snapshot-invalid",
                    "platform": "shopify",
                    "shop_id": "shop-1",
                    "batch_id": "batch-1",
                }
            )
        )

        assert result.status == "failed"
        assert "not the active ready snapshot" in result.error

    asyncio.run(scenario())
