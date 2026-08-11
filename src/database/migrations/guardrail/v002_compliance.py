"""v002: guardrail 库 sensitive_keywords / sensitive_regex_rules 表(M2 合规审核).

沿用 ir-ops 表设计, 加 word_normalized(小写归一)便于匹配. 命中全 blocked(决策⑥).
"""

from __future__ import annotations

from src.database.models import SensitiveKeyword, SensitiveRegexRule


def migrate(migrator, database):  # noqa: ARG001
    for model in (SensitiveKeyword, SensitiveRegexRule):
        if not model.table_exists():
            model.create_table(safe=True)
