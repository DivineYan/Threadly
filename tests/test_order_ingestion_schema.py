from src.database.models import ActiveOrderSnapshot, OrderSnapshot, OrderSnapshotLine


def test_order_snapshot_scope_and_line_constraints_are_unique():
    assert (("platform", "shop_id", "batch_id"), True) in OrderSnapshot._meta.indexes
    assert (("snapshot_id", "line_no"), True) in OrderSnapshotLine._meta.indexes
    assert (("snapshot_id", "order_id"), True) in OrderSnapshotLine._meta.indexes
    assert ActiveOrderSnapshot._meta.primary_key.field_names == ("platform", "shop_id")
