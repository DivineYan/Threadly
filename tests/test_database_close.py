import asyncio

from src.database import DatabaseManager


def test_database_manager_closes_async_connection_pools():
    class FakeDatabase:
        def __init__(self):
            self.closed = False

        async def aio_close(self):
            self.closed = True

        def close(self):
            self.closed = True

    async def scenario():
        manager = DatabaseManager()
        first = FakeDatabase()
        second = FakeDatabase()
        manager._databases["ops"] = first
        manager._databases["guardrail"] = second

        await manager.close_all()

        assert first.closed is True
        assert second.closed is True
        assert manager._databases == {}

    asyncio.run(scenario())
