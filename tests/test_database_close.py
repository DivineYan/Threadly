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
        database = FakeDatabase()
        manager._databases["ops"] = database

        await manager.close_all()

        assert database.closed is True

    asyncio.run(scenario())
