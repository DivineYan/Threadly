"""v001: guardrail 库 leaf_registration 表.

字段与 docs/m1-ddl.md §3 对齐. (model_config 等沿用 ir-ops 表, M1 不在此建.)
建新表用 Model.create_table(safe=True).
"""

from __future__ import annotations

from src.database.models import LeafRegistration


def migrate(migrator, database):  # noqa: ARG001
    if not LeafRegistration.table_exists():
        LeafRegistration.create_table(safe=True)
