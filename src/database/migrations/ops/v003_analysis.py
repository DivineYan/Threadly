"""v003: ops 库 analysis_result 表(M3 分析 + 血统).

血统三元组: snapshot_fingerprint + prompt_variant_id + dag_template_code/version.
字段与 docs/m3-tech-design.md §3.2 对齐.
"""

from __future__ import annotations

from src.database.models import AnalysisResult


def migrate(migrator, database):  # noqa: ARG001
    if not AnalysisResult.table_exists():
        AnalysisResult.create_table(safe=True)
