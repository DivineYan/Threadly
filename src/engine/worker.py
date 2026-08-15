"""Worker 进程入口(①B 决策: API 与 worker 分离).

运行: python -m src.engine.worker
共享 settings/database/models, 不绑 uvicorn. 跑 JobManager 调度循环.
"""

from __future__ import annotations

import asyncio
import signal
import sys

# Windows: aiopg 需要 SelectorEventLoop
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from loguru import logger as log

from src.config import get_settings
from src.database import init_database, close_database
from src.database.connection_budget import validate_connection_budget
import src.fulfillment  # noqa: F401  触发节点 handler 注册
import src.imagegen  # noqa: F401
import src.analysis  # noqa: F401
from src.engine.job_manager import JobManager
from src.engine.job_reaper import JobReaper
from src.engine.scheduler.base import DbPollScheduler


async def main() -> None:
    settings = get_settings()
    budget = validate_connection_budget(settings)
    log.info(
        "database budget role=worker required={} available={} process_max={}",
        budget.required,
        budget.available,
        budget.worker_per_process,
    )
    db_manager = init_database(settings, databases=("ops", "guardrail"))
    # 迁移由 `python -m src.database.migrate` 单独跑, worker 只连库

    mgr = JobManager(settings.engine)
    await mgr.start()
    reaper = JobReaper(
        poll_interval_seconds=settings.engine.reaper_poll_interval_seconds,
        max_attempts=settings.engine.max_job_attempts,
    )
    await reaper.start()
    # M3: DbPollScheduler(cron 触发, 补 M1 第 8 项)
    sched = DbPollScheduler(poll_interval=settings.engine.queue_poll_interval_seconds)
    await sched.start()
    log.info("Worker ready, Ctrl+C 退出")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass  # Windows 不支持 add_signal_handler, 退化到 KeyboardInterrupt

    try:
        await stop.wait()
    finally:
        log.info("收到停止信号, 关闭中...")
        await sched.stop()
        await reaper.stop()
        await mgr.stop()
        await close_database()


def run() -> None:
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("KeyboardInterrupt, 退出")


if __name__ == "__main__":
    run()
