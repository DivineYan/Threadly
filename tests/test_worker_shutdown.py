import asyncio

from src.config import EngineSettings
from src.engine.job_manager import JobManager


def test_stop_waits_for_task_that_finishes_inside_grace_period():
    async def scenario():
        manager = JobManager(EngineSettings(graceful_shutdown_seconds=1))
        completed = asyncio.Event()

        async def finish_soon():
            await asyncio.sleep(0.01)
            completed.set()

        task = asyncio.create_task(finish_soon())
        manager._running_tasks.add(task)
        task.add_done_callback(manager._running_tasks.discard)

        await manager.stop()

        assert completed.is_set()
        assert not task.cancelled()

    asyncio.run(scenario())


def test_stop_cancels_local_task_after_grace_period():
    async def scenario():
        manager = JobManager(EngineSettings(graceful_shutdown_seconds=0))
        task = asyncio.create_task(asyncio.Event().wait())
        manager._running_tasks.add(task)
        task.add_done_callback(manager._running_tasks.discard)

        await manager.stop()

        assert task.cancelled()
        assert manager._running_tasks == set()

    asyncio.run(scenario())
