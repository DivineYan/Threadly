import pytest

from src.config.settings import DatabaseSettings


def _required(monkeypatch, prefix: str = "OPS") -> None:
    monkeypatch.setenv(f"{prefix}_DATABASE_NAME", "cogniflow_ops")
    monkeypatch.setenv(f"{prefix}_DATABASE_HOST", "localhost")
    monkeypatch.setenv(f"{prefix}_DATABASE_PORT", "5432")
    monkeypatch.setenv(f"{prefix}_DATABASE_USER", "postgres")
    monkeypatch.setenv(f"{prefix}_DATABASE_PASSWORD", "secret")


def test_database_pool_defaults_are_bounded(monkeypatch):
    _required(monkeypatch)
    monkeypatch.delenv("OPS_DATABASE_POOL_MIN_SIZE", raising=False)
    monkeypatch.delenv("OPS_DATABASE_POOL_MAX_SIZE", raising=False)

    settings = DatabaseSettings.from_env("OPS")

    assert settings.pool_min_size == 1
    assert settings.pool_max_size == 4


def test_database_pool_reads_environment(monkeypatch):
    _required(monkeypatch)
    monkeypatch.setenv("OPS_DATABASE_POOL_MIN_SIZE", "0")
    monkeypatch.setenv("OPS_DATABASE_POOL_MAX_SIZE", "2")

    settings = DatabaseSettings.from_env("OPS")

    assert (settings.pool_min_size, settings.pool_max_size) == (0, 2)


@pytest.mark.parametrize(("minimum", "maximum"), [(-1, 2), (2, 1), (0, 0)])
def test_database_pool_rejects_invalid_bounds(monkeypatch, minimum, maximum):
    _required(monkeypatch)
    monkeypatch.setenv("OPS_DATABASE_POOL_MIN_SIZE", str(minimum))
    monkeypatch.setenv("OPS_DATABASE_POOL_MAX_SIZE", str(maximum))

    with pytest.raises(ValueError, match="pool"):
        DatabaseSettings.from_env("OPS")
