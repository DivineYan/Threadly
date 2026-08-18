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
import src.orders  # noqa: F401
from src.engine.job_manager import JobManager
from src.engine.job_reaper import JobReaper
from src.engine.scheduler.base import DbPollScheduler
from src.ingestion.outbox_dispatcher import OutboxDispatcher
from src.ingestion.consumer import KafkaOrderConsumer
from src.ingestion.reaper import SnapshotReaper
from src.ingestion.service import process_event, process_event_batch
from src.engine.redis_client import redis_cache
from src.engine.cache_invalidator import cache_invalidator
from src.leaf.config_cache import leaf_config_cache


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

    # M6: Redis L2 + Pub/Sub 失效订阅. 不可用时降级直查 PG, 不阻塞启动.
    await redis_cache.start()
    leaf_config_cache._l2 = redis_cache  # 注入 L2(单例惰性接)
    cache_invalidator.attach_leaf_config_cache(leaf_config_cache)

    mgr = JobManager(settings.engine)
    cache_invalidator.attach_template_cache(mgr.template_cache)
    await mgr.start()
    await cache_invalidator.start()
    reaper = JobReaper(
        poll_interval_seconds=settings.engine.reaper_poll_interval_seconds,
        max_attempts=settings.engine.max_job_attempts,
    )
    await reaper.start()
    snapshot_reaper = SnapshotReaper(
        poll_interval_seconds=settings.kafka.reaper_poll_interval_seconds
    )
    await snapshot_reaper.start()
    outbox_dispatcher = OutboxDispatcher(
        poll_interval_seconds=settings.kafka.outbox_poll_interval_seconds
    )
    await outbox_dispatcher.start()
    kafka_consumer = None
    if settings.kafka.enabled:
        kafka_consumer = KafkaOrderConsumer(
            settings.kafka, process_event, process_batch=process_event_batch
        )
        await kafka_consumer.start()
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
        if kafka_consumer is not None:
            await kafka_consumer.stop()
        await outbox_dispatcher.stop()
        await snapshot_reaper.stop()
        await sched.stop()
        await reaper.stop()
        await cache_invalidator.stop()
        await mgr.stop()
        await redis_cache.stop()
        await close_database()


def run() -> None:
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("KeyboardInterrupt, 退出")


if __name__ == "__main__":
    run()
