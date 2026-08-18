import asyncio
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from src.config import get_settings
from src.database import close_database, init_database
from src.database.models import OrderSnapshot
from src.ingestion.reaper import SnapshotReaper


def _require_database() -> None:
    if not Path(os.getenv("ENV_FILE", ".env")).exists():
        pytest.skip("integration test requires ENV_FILE")


def _run(scenario) -> None:
    loop = asyncio.SelectorEventLoop()
    try:
        loop.run_until_complete(scenario())
    finally:
        loop.close()


def test_snapshot_reaper_expires_only_past_deadline_receiving_rows():
    _require_database()

    async def scenario() -> None:
        init_database(get_settings(), databases=("ops",))
        token = uuid4().hex
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        common = {
            "platform": "shopify",
            "shop_id": f"reaper-shop-{token}",
            "expected_count": 1,
            "status": "RECEIVING",
        }
        expired_id = f"snapshot-expired-{token}"
        fresh_id = f"snapshot-fresh-{token}"
        try:
            await OrderSnapshot.aio_create(
                id=expired_id,
                batch_id=f"batch-expired-{token}",
                deadline_at=now - timedelta(seconds=1),
                **common,
            )
            await OrderSnapshot.aio_create(
                id=fresh_id,
                batch_id=f"batch-fresh-{token}",
                deadline_at=now + timedelta(seconds=60),
                **common,
            )

            reaper = SnapshotReaper(poll_interval_seconds=60)
            assert await reaper.reap_once(now) == 1

            expired = await OrderSnapshot.aio_get(OrderSnapshot.id == expired_id)
            fresh = await OrderSnapshot.aio_get(OrderSnapshot.id == fresh_id)
            assert expired.status == "EXPIRED"
            assert fresh.status == "RECEIVING"
        finally:
            await OrderSnapshot.delete().where(
                OrderSnapshot.shop_id == common["shop_id"]
            ).aio_execute()
            await close_database()

    _run(scenario)
