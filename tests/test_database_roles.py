from types import SimpleNamespace

import pytest

from src.database import DatabaseManager


def _settings():
    return SimpleNamespace(
        ops_database=object(),
        guardrail_database=object(),
        auth_database=object(),
        logs_database=object(),
    )


def _record_initialization(monkeypatch, manager):
    names = []

    def fake_init(name, settings):
        names.append(name)
        database = object()
        manager._databases[name] = database
        return database

    monkeypatch.setattr(manager, "_init_database", fake_init)
    return names


def test_initialize_only_selected_databases(monkeypatch):
    manager = DatabaseManager()
    names = _record_initialization(monkeypatch, manager)

    manager.initialize(_settings(), databases=("ops", "guardrail"))

    assert names == ["ops", "guardrail"]
    assert set(manager._databases) == {"ops", "guardrail"}


def test_initialize_rejects_unknown_database_before_opening_any_pool(monkeypatch):
    manager = DatabaseManager()
    names = _record_initialization(monkeypatch, manager)

    with pytest.raises(ValueError, match="unknown database"):
        manager.initialize(_settings(), databases=("ops", "missing"))

    assert names == []


def test_initialize_rejects_duplicate_database_before_opening_any_pool(monkeypatch):
    manager = DatabaseManager()
    names = _record_initialization(monkeypatch, manager)

    with pytest.raises(ValueError, match="duplicate database"):
        manager.initialize(_settings(), databases=("ops", "ops"))

    assert names == []


def test_initialize_defaults_to_all_databases(monkeypatch):
    manager = DatabaseManager()
    names = _record_initialization(monkeypatch, manager)

    manager.initialize(_settings())

    assert names == ["ops", "guardrail", "auth", "logs"]
