"""Pure connection-budget arithmetic for API and Worker topology."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from src.config import ConnectionBudgetSettings, DatabaseSettings


class BudgetedSettings(Protocol):
    ops_database: DatabaseSettings
    guardrail_database: DatabaseSettings
    connection_budget: ConnectionBudgetSettings


@dataclass(frozen=True)
class ConnectionBudget:
    required: int
    available: int
    api_per_process: int
    worker_per_process: int


def calculate_connection_budget(settings: BudgetedSettings) -> ConnectionBudget:
    per_process = (
        settings.ops_database.pool_max_size + settings.guardrail_database.pool_max_size
    )
    topology = settings.connection_budget
    required = (
        topology.reserved_connections
        + topology.api_processes * per_process
        + topology.worker_processes * per_process
    )
    return ConnectionBudget(
        required=required,
        available=topology.max_connections,
        api_per_process=per_process,
        worker_per_process=per_process,
    )


def validate_connection_budget(settings: BudgetedSettings) -> ConnectionBudget:
    budget = calculate_connection_budget(settings)
    if budget.required > budget.available:
        raise ValueError(
            "database connection budget exceeded: "
            f"required={budget.required}, available={budget.available}"
        )
    return budget


__all__ = ["ConnectionBudget", "calculate_connection_budget", "validate_connection_budget"]
