"""v005: 产品素材与 Prompt A/B 实验表。"""

from src.database.models import (
    ExperimentAssignment,
    ExperimentMetricSnapshot,
    Product,
    ProductImport,
    PromptExperiment,
)


def migrate(migrator, database):  # noqa: ARG001
    for model in (
        ProductImport,
        Product,
        PromptExperiment,
        ExperimentAssignment,
        ExperimentMetricSnapshot,
    ):
        if not model.table_exists():
            model.create_table(safe=True)
