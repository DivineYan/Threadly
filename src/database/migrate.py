"""迁移命令入口: python -m src.database.migrate

两个业务进程(API / worker)都不自动跑迁移, 用本命令单独跑(部署期).
连库 → run_all_migrations(ops/guardrail) → 退出.
"""

from __future__ import annotations

from loguru import logger as log

from src.config import get_settings
from src.database import init_database, run_all_migrations, close_database


def main() -> None:
    settings = get_settings()
    db_manager = init_database(settings, databases=("ops", "guardrail"))
    run_all_migrations(db_manager)
    log.info("迁移完成")
    # DatabaseManager.close_all 是 async, 这里同步退出进程, 连接随进程关闭
    try:
        import asyncio
        asyncio.run(close_database())
    except Exception:
        pass


if __name__ == "__main__":
    main()
