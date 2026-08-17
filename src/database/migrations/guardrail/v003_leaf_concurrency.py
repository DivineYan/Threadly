"""v003: leaf_registration 加全局并发上限字段(M6 限流).

concurrency_limit: 该叶子全系统允许的最大并发调用量. null=不限流(退本地 SlotPool).
配合 Redis Lua 带租约令牌实现跨 Worker 全局并发控制.
"""

from __future__ import annotations


def migrate(migrator, database):  # noqa: ARG001
    database.execute_sql(
        """
        SET LOCAL lock_timeout = '5s';
        ALTER TABLE leaf_registration
            ADD COLUMN IF NOT EXISTS concurrency_limit INTEGER;
        """
    )
