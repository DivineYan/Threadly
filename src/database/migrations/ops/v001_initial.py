"""v001: ops 库初始表.

建 workflow_template / trigger / job / node_instance / artefact / span / schema_version.
字段定义与 docs/m1-ddl.md §2 对齐, 模型在 src/database/models.py.

playhouse.migrate 的 PostgresqlMigrator 只用于 alter(加列/改列/加索引);
建新表用 Model.create_table(safe=True)(同步, 在 allow_sync 上下文跑).
schema_version 由 _bootstrap_schema_version 预建, 这里不重复.
"""

from __future__ import annotations

from src.database.models import (
    Artefact,
    Job,
    NodeInstance,
    Span,
    Trigger,
    WorkflowTemplate,
)


def migrate(migrator, database):  # noqa: ARG001
    # 顺序: 无外键依赖的先建. create_table 是 peewee 模型类方法(同步).
    for model in (WorkflowTemplate, Trigger, Job, NodeInstance, Artefact, Span):
        if not model.table_exists():
            model.create_table(safe=True)
