"""v002: ops 库 prompt/prompt_variant 表(M2 生图 + 灰度).

字段与 docs/m2-tech-design.md §2 对齐. 模板拼装(决策⑦B), 灰度字段在 variant.
"""

from __future__ import annotations

from src.database.models import Prompt, PromptVariant


def migrate(migrator, database):  # noqa: ARG001
    for model in (Prompt, PromptVariant):
        if not model.table_exists():
            model.create_table(safe=True)
