"""v004: ops 库 comments 表(多源评论归一落库).

各评论源 adapter 拉取后落库于此, 带 content_type(adapter 补的业务类型)供分析分流.
"""

from __future__ import annotations

from src.database.models import Comment


def migrate(migrator, database):  # noqa: ARG001
    if not Comment.table_exists():
        Comment.create_table(safe=True)
