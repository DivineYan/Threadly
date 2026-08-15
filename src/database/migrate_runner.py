"""Migration runner: playhouse.migrate + schema_version 版本追踪.

机制(m1-ddl.md §4):
1. bootstrap 建 schema_version 表
2. 查 max(version) → 按序跑未应用的 vXXX_*.py
3. 单版本事务包裹, 成功记版本, 失败回滚该版本

playhouse.migrate 同步, 用 allow_sync() 上下文跑(部署期, 不在请求路径).
每个迁移文件定义 migrate(migrator, database).
"""

from __future__ import annotations

import importlib
import re
from pathlib import Path

from loguru import logger as log
from playhouse.migrate import PostgresqlMigrator, migrate

_MIGRATIONS_PACKAGE = {
    "ops": "src.database.migrations.ops",
    "guardrail": "src.database.migrations.guardrail",
}


def _validate_unique_versions(files: list[Path]) -> None:
    seen: dict[int, Path] = {}
    for path in files:
        match = re.match(r"v(\d+)_", path.name)
        if match is None:
            continue
        version = int(match.group(1))
        previous = seen.get(version)
        if previous is not None:
            raise ValueError(
                f"duplicate migration version {version}: {previous.name}, {path.name}"
            )
        seen[version] = path


def _bootstrap_schema_version(database) -> None:
    """Ensure schema_version table exists (chicken-and-egg bootstrap)."""
    database.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS schema_version (
            version   INTEGER PRIMARY KEY,
            name      VARCHAR(200) NOT NULL,
            applied_at TIMESTAMP NOT NULL DEFAULT NOW()
        )
        """
    )


def _current_version(database) -> int:
    row = database.execute_sql("SELECT COALESCE(MAX(version), 0) FROM schema_version").fetchone()
    return int(row[0]) if row and row[0] is not None else 0


def run_migrations(database, db_name: str) -> None:
    """Run pending migrations for a single database.

    Args:
        database: a peewee PooledPostgresqlDatabase (synchronous access via allow_sync).
        db_name: 'ops' or 'guardrail' — selects the migrations package.
    """
    package = _MIGRATIONS_PACKAGE.get(db_name)
    if package is None:
        log.warning("No migrations package for db '{}', skip", db_name)
        return

    migrations_dir = Path(importlib.import_module(package).__file__).parent
    files = sorted(
        f for f in migrations_dir.glob("v*.py")
        if re.match(r"v\d+_", f.name)
    )
    _validate_unique_versions(files)
    if not files:
        log.info("No migration files for db '{}'", db_name)
        return

    with database.allow_sync():
        _bootstrap_schema_version(database)
        current = _current_version(database)
        migrator = PostgresqlMigrator(database)

        for f in files:
            version = int(re.match(r"v(\d+)_", f.name).group(1))
            if version <= current:
                continue
            mod_name = f"{package}.{f.stem}"
            log.info("Apply migration {} (v{})", mod_name, version)
            try:
                mod = importlib.import_module(mod_name)
                with database.atomic():
                    mod.migrate(migrator, database)
                    database.execute_sql(
                        "INSERT INTO schema_version(version, name) VALUES (%s, %s)",
                        (version, f.stem),
                    )
            except Exception:
                log.exception("Migration {} v{} failed, rolled back", mod_name, version)
                raise


__all__ = ["run_migrations", "PostgresqlMigrator", "migrate"]
