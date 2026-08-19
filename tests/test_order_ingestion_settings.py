import pytest

from src.config.settings import KafkaSettings


def test_kafka_settings_use_order_ingestion_defaults(monkeypatch):
    for name in (
        "KAFKA_ENABLED",
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_ORDER_TOPIC",
        "KAFKA_ORDER_GROUP_ID",
        "KAFKA_POLL_RECORDS",
        "KAFKA_QUEUE_CAPACITY",
        "KAFKA_PROCESSOR_CONCURRENCY",
        "KAFKA_MICROBATCH_SIZE",
        "KAFKA_MICROBATCH_FLUSH_TIMEOUT_MS",
        "KAFKA_PAUSE_HIGH_WATERMARK",
        "KAFKA_RESUME_LOW_WATERMARK",
        "KAFKA_BATCH_DEADLINE_SECONDS",
        "KAFKA_OUTBOX_POLL_INTERVAL_SECONDS",
        "KAFKA_REAPER_POLL_INTERVAL_SECONDS",
    ):
        monkeypatch.delenv(name, raising=False)

    settings = KafkaSettings.from_env()

    assert settings.enabled is False
    assert settings.bootstrap_servers == "127.0.0.1:9092"
    assert settings.topic == "order.snapshot.v1"
    assert settings.group_id == "cogniflow-order-ingestion-v1"
    assert settings.queue_capacity == 1000
    assert settings.processor_concurrency == 4
    assert settings.microbatch_size == 250
    assert settings.microbatch_flush_timeout_ms == 100
    assert settings.resume_low_watermark < settings.pause_high_watermark


def test_kafka_settings_never_enable_auto_commit(monkeypatch):
    monkeypatch.setenv("KAFKA_ENABLE_AUTO_COMMIT", "true")

    assert KafkaSettings.from_env().enable_auto_commit is False


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("queue_capacity", 0),
        ("queue_capacity", -1),
        ("processor_concurrency", 0),
        ("processor_concurrency", -1),
        ("microbatch_size", 0),
        ("microbatch_flush_timeout_ms", 0),
    ),
)
def test_kafka_settings_reject_non_positive_capacities(field, value):
    values = {field: value}

    with pytest.raises(ValueError, match="capacities|concurrency"):
        KafkaSettings(**values)
