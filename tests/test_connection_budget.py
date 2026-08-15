from types import SimpleNamespace

import pytest

from src.config.settings import ConnectionBudgetSettings, DatabaseSettings, EngineSettings, Settings
from src.database.connection_budget import calculate_connection_budget, validate_connection_budget


def _database(maximum: int = 4) -> DatabaseSettings:
    return DatabaseSettings(
        name="db",
        host="localhost",
        port=5432,
        user="postgres",
        password="secret",
        pool_min_size=1,
        pool_max_size=maximum,
    )


def _settings(max_connections: int = 100):
    return SimpleNamespace(
        ops_database=_database(),
        guardrail_database=_database(),
        connection_budget=ConnectionBudgetSettings(
            max_connections=max_connections,
            reserved_connections=10,
            api_processes=1,
            worker_processes=4,
        ),
    )


def test_calculate_connection_budget_for_declared_topology():
    budget = calculate_connection_budget(_settings())

    assert budget.api_per_process == 8
    assert budget.worker_per_process == 8
    assert budget.required == 50
    assert budget.available == 100


def test_validate_connection_budget_rejects_oversized_topology():
    with pytest.raises(ValueError, match=r"required=50.*available=40"):
        validate_connection_budget(_settings(max_connections=40))


def test_connection_budget_defaults(monkeypatch):
    for name in (
        "POSTGRES_MAX_CONNECTIONS",
        "POSTGRES_RESERVED_CONNECTIONS",
        "API_PROCESS_COUNT",
        "WORKER_COUNT",
    ):
        monkeypatch.delenv(name, raising=False)

    budget = ConnectionBudgetSettings.from_env()

    assert budget.max_connections == 100
    assert budget.reserved_connections == 10
    assert budget.api_processes == 1
    assert budget.worker_processes == 1


def test_settings_constructor_keeps_previous_call_shape():
    database = _database()

    settings = Settings(
        server=object(),
        ops_database=database,
        auth_database=database,
        guardrail_database=database,
        logs_database=database,
        auth=object(),
        engine=EngineSettings(),
    )

    assert settings.connection_budget == ConnectionBudgetSettings()


def test_budget_and_engine_read_same_worker_count(monkeypatch):
    monkeypatch.setenv("WORKER_COUNT", "4")

    assert ConnectionBudgetSettings.from_env().worker_processes == EngineSettings.from_env().worker_count


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("POSTGRES_MAX_CONNECTIONS", "0"),
        ("POSTGRES_RESERVED_CONNECTIONS", "-1"),
        ("API_PROCESS_COUNT", "0"),
        ("WORKER_COUNT", "0"),
    ],
)
def test_connection_budget_rejects_invalid_counts(monkeypatch, name, value):
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match="connection budget"):
        ConnectionBudgetSettings.from_env()
