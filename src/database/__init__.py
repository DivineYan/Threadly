"""peewee-async database initialization and helpers.

沿用 ir-ops DatabaseManager 结构, 加 ops 库 + 迁移. M1 核心改动:
- 新增 ops 数据库代理
- 建表从 ir-ops 的 create_tables(safe=True) 改为 playhouse.migrate 版本化迁移
- auth/logs 库 M1 暂沿用 ir-ops 自动建表兜底(无模型, 留空表组)
"""

from __future__ import annotations

import inspect
from collections.abc import Collection
from typing import Dict, Optional

import peewee_async
from loguru import logger as log

from src.config import DatabaseSettings, Settings
from src.database.models import (
    Artefact,
    ActiveOrderSnapshot,
    IngestionEvent,
    Job,
    LeafRegistration,
    NodeInstance,
    OrderSnapshot,
    OrderSnapshotLine,
    OutboxEvent,
    SchemaVersion,
    Span,
    Trigger,
    WorkflowTemplate,
    auth_database_proxy,
    guardrail_database_proxy,
    logs_database_proxy,
    ops_database_proxy,
)


class DatabaseManager:
    """管理多数据库连接(沿用 ir-ops 风格, 适配 peewee-async 2.x).

    2.x 变化: PooledPostgresqlDatabase → PostgresqlDatabase(内置池化 via backend).
    AioModel 的 aio_create/aio_get_or_none/aio_save/query.aio_execute 在 2.x 保留.
    """

    def __init__(self) -> None:
        self._databases: Dict[str, peewee_async.PostgresqlDatabase] = {}
        self._settings: Optional[Settings] = None

    def initialize(
        self,
        settings: Settings,
        databases: Collection[str] | None = None,
    ) -> None:
        self._settings = settings
        database_settings = {
            "ops": settings.ops_database,
            "guardrail": settings.guardrail_database,
            "auth": settings.auth_database,
            "logs": settings.logs_database,
        }
        database_proxies = {
            "ops": ops_database_proxy,
            "guardrail": guardrail_database_proxy,
            "auth": auth_database_proxy,
            "logs": logs_database_proxy,
        }
        selected = tuple(databases) if databases is not None else tuple(database_settings)
        if len(selected) != len(set(selected)):
            raise ValueError("duplicate database names are not allowed")
        unknown = set(selected) - set(database_settings)
        if unknown:
            raise ValueError(f"unknown database: {', '.join(sorted(unknown))}")

        for name in selected:
            database = self._init_database(name, database_settings[name])
            database_proxies[name].initialize(database)
        log.info("database pools {}", self.pool_snapshot())

    def _init_database(
        self, name: str, db_settings: DatabaseSettings
    ) -> peewee_async.PostgresqlDatabase:
        database = peewee_async.PostgresqlDatabase(
            db_settings.name,
            user=db_settings.user,
            password=db_settings.password,
            host=db_settings.host,
            port=db_settings.port,
            options="-c timezone=UTC",
            pool_params={
                "minsize": db_settings.pool_min_size,
                "maxsize": db_settings.pool_max_size,
            },
        )
        try:
            database.connect()
        except Exception as e:
            log.error("{} 数据库连接失败: {}, 尝试建库", name, e)
            temp_db = peewee_async.PostgresqlDatabase(
                "postgres",
                user=db_settings.user,
                password=db_settings.password,
                host=db_settings.host,
                port=db_settings.port,
                options="-c timezone=UTC",
                pool_params={"minsize": 1, "maxsize": 1},
            )
            try:
                temp_db.connect()
                temp_db.set_allow_sync(True)
                temp_db.execute_sql(f'''CREATE DATABASE "{db_settings.name}"''')
                log.info("Create database {}", db_settings.name)
            finally:
                temp_db.close()
            database.connect()
        database.close()
        database.set_allow_sync(False)
        self._databases[name] = database
        return database

    def get_database(self, name: str) -> peewee_async.PostgresqlDatabase:
        if name not in self._databases:
            raise RuntimeError(f"Database '{name}' has not been initialised.")
        return self._databases[name]

    def get_ops_database(self) -> peewee_async.PostgresqlDatabase:
        return self.get_database("ops")

    def get_guardrail_database(self) -> peewee_async.PostgresqlDatabase:
        return self.get_database("guardrail")

    def pool_snapshot(self) -> dict[str, dict[str, int | bool | None]]:
        snapshot: dict[str, dict[str, int | bool | None]] = {}
        for name, database in self._databases.items():
            params = getattr(database, "pool_params", {})
            backend = getattr(database, "pool_backend", None)
            pool = getattr(backend, "pool", None)
            used = getattr(pool, "_used", None)
            free = getattr(pool, "_free", None)
            snapshot[name] = {
                "min_size": params.get("minsize"),
                "max_size": params.get("maxsize"),
                "connected": bool(getattr(backend, "is_connected", False)),
                "used": len(used) if used is not None else None,
                "free": len(free) if free is not None else None,
            }
        return snapshot

    async def close_all(self) -> None:
        for name, database in self._databases.items():
            close_callable = getattr(database, "aio_close", None)
            if not callable(close_callable):
                close_callable = getattr(database, "close", None)
            if callable(close_callable):
                result = close_callable()
                if inspect.isawaitable(result):
                    await result
            sync_close = getattr(database, "close", None)
            if callable(sync_close):
                sync_close()
            log.info("已关闭 {} 数据库连接", name)
        self._databases.clear()


# ---- module-level helpers (沿用 ir-ops 接口) ----

_db_manager: Optional[DatabaseManager] = None


def init_database(
    settings: Settings,
    databases: Collection[str] | None = None,
) -> DatabaseManager:
    global _db_manager
    _db_manager = DatabaseManager()
    _db_manager.initialize(settings, databases=databases)
    return _db_manager


def get_database_manager() -> DatabaseManager:
    if _db_manager is None:
        raise RuntimeError("databases have not been initialised.")
    return _db_manager


def get_ops_database() -> peewee_async.PostgresqlDatabase:
    return get_database_manager().get_ops_database()


def get_guardrail_database() -> peewee_async.PostgresqlDatabase:
    return get_database_manager().get_guardrail_database()


async def close_database() -> None:
    global _db_manager
    if _db_manager is None:
        return
    await _db_manager.close_all()
    _db_manager = None


def run_all_migrations(db_manager: DatabaseManager) -> None:
    """对 ops / guardrail 库跑未应用的迁移."""
    from src.database.migrate_runner import run_migrations

    for name in ("ops", "guardrail"):
        db = db_manager.get_database(name)
        with db.allow_sync():
            run_migrations(db, name)


__all__ = [
    "DatabaseManager",
    "init_database",
    "close_database",
    "get_database_manager",
    "get_ops_database",
    "get_guardrail_database",
    "run_all_migrations",
    "IngestionEvent",
    "OrderSnapshot",
    "OrderSnapshotLine",
    "ActiveOrderSnapshot",
    "OutboxEvent",
]
