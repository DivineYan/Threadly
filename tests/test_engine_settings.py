import pytest

from src.config.settings import EngineSettings


def test_engine_settings_use_safe_lease_defaults(monkeypatch):
    for name in (
        "JOB_LEASE_SECONDS",
        "HEARTBEAT_INTERVAL_SECONDS",
        "REAPER_POLL_INTERVAL_SECONDS",
        "MAX_JOB_ATTEMPTS",
        "GRACEFUL_SHUTDOWN_SECONDS",
        "CLAIM_BATCH_SIZE",
    ):
        monkeypatch.delenv(name, raising=False)

    settings = EngineSettings.from_env()

    assert settings.job_lease_seconds == 60
    assert settings.heartbeat_interval_seconds == 20
    assert settings.reaper_poll_interval_seconds == 10
    assert settings.max_job_attempts == 3
    assert settings.graceful_shutdown_seconds == 30
    assert settings.claim_batch_size == settings.slot_pool_size


def test_engine_settings_reject_heartbeat_not_shorter_than_lease(monkeypatch):
    monkeypatch.setenv("JOB_LEASE_SECONDS", "20")
    monkeypatch.setenv("HEARTBEAT_INTERVAL_SECONDS", "20")

    with pytest.raises(ValueError, match="heartbeat"):
        EngineSettings.from_env()
