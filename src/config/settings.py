"""Environment-driven application settings (沿用 ir-ops 同构风格)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Final

from dotenv import load_dotenv

ENV_FILE: Final[str] = os.getenv("ENV_FILE", ".env")


def _load_env() -> None:
    load_dotenv(ENV_FILE)


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or value == "":
        raise ValueError(f"Environment variable '{name}' is required.")
    return value


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw and raw != "" else default


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw and raw != "" else default


@dataclass(frozen=True)
class ServerSettings:
    port: int

    @classmethod
    def from_env(cls) -> "ServerSettings":
        return cls(port=_int_env("PORT", 8000))


@dataclass(frozen=True)
class DatabaseSettings:
    name: str
    host: str
    port: int
    user: str
    password: str
    pool_min_size: int = 1
    pool_max_size: int = 4

    def __post_init__(self) -> None:
        if self.pool_min_size < 0 or self.pool_max_size < 1:
            raise ValueError("database pool bounds require min >= 0 and max >= 1")
        if self.pool_min_size > self.pool_max_size:
            raise ValueError("database pool min cannot exceed max")

    @classmethod
    def from_env(cls, prefix: str) -> "DatabaseSettings":
        return cls(
            name=_require_env(f"{prefix}_DATABASE_NAME"),
            host=_require_env(f"{prefix}_DATABASE_HOST"),
            port=int(_require_env(f"{prefix}_DATABASE_PORT")),
            user=_require_env(f"{prefix}_DATABASE_USER"),
            password=_require_env(f"{prefix}_DATABASE_PASSWORD"),
            pool_min_size=_int_env(f"{prefix}_DATABASE_POOL_MIN_SIZE", 1),
            pool_max_size=_int_env(f"{prefix}_DATABASE_POOL_MAX_SIZE", 4),
        )


@dataclass(frozen=True)
class JWTSettings:
    secret: str
    algorithm: str = "HS256"
    access_token_expire_minutes: int = 30
    refresh_token_expire_days: int = 7

    @classmethod
    def from_env(cls) -> "JWTSettings":
        return cls(
            secret=_require_env("JWT_SECRET"),
            algorithm=os.getenv("JWT_ALGORITHM", "HS256"),
            access_token_expire_minutes=_int_env("JWT_ACCESS_TOKEN_EXPIRE_MINUTES", 30),
            refresh_token_expire_days=_int_env("JWT_REFRESH_TOKEN_EXPIRE_DAYS", 7),
        )


@dataclass(frozen=True)
class PasswordSettings:
    bcrypt_rounds: int = 12
    min_length: int = 8

    @classmethod
    def from_env(cls) -> "PasswordSettings":
        return cls(
            bcrypt_rounds=_int_env("PASSWORD_BCRYPT_ROUNDS", 12),
            min_length=_int_env("PASSWORD_MIN_LENGTH", 8),
        )


@dataclass(frozen=True)
class RateLimitSettings:
    ip_per_minute: int = 100
    user_per_minute: int = 5
    lock_duration_minutes: int = 15

    @classmethod
    def from_env(cls) -> "RateLimitSettings":
        return cls(
            ip_per_minute=_int_env("RATE_LIMIT_IP_PER_MINUTE", 100),
            user_per_minute=_int_env("RATE_LIMIT_USER_PER_MINUTE", 5),
            lock_duration_minutes=_int_env("RATE_LIMIT_LOCK_DURATION_MINUTES", 15),
        )


@dataclass(frozen=True)
class AuthSettings:
    jwt: JWTSettings
    password: PasswordSettings
    rate_limit: RateLimitSettings

    @classmethod
    def from_env(cls) -> "AuthSettings":
        return cls(
            jwt=JWTSettings.from_env(),
            password=PasswordSettings.from_env(),
            rate_limit=RateLimitSettings.from_env(),
        )


@dataclass(frozen=True)
class EngineSettings:
    """引擎运行参数(M1 新增)."""
    slot_pool_size: int = 8
    queue_poll_interval_seconds: int = 2
    circuit_failure_threshold: int = 5
    circuit_cooldown_seconds: int = 60
    circuit_half_open_probes: int = 1
    worker_count: int = 1  # M1 单worker; M2 多worker>1 触发节点抢占分支
    job_lease_seconds: int = 60
    heartbeat_interval_seconds: int = 20
    reaper_poll_interval_seconds: int = 10
    max_job_attempts: int = 3
    graceful_shutdown_seconds: int = 30
    claim_batch_size: int = 8

    def __post_init__(self) -> None:
        if not 0 < self.heartbeat_interval_seconds < self.job_lease_seconds:
            raise ValueError("heartbeat interval must be positive and shorter than job lease")

    @classmethod
    def from_env(cls) -> "EngineSettings":
        slot_pool_size = _int_env("SLOT_POOL_SIZE", 8)
        return cls(
            slot_pool_size=slot_pool_size,
            queue_poll_interval_seconds=_int_env("QUEUE_POLL_INTERVAL_SECONDS", 2),
            circuit_failure_threshold=_int_env("CIRCUIT_FAILURE_THRESHOLD", 5),
            circuit_cooldown_seconds=_int_env("CIRCUIT_COOLDOWN_SECONDS", 60),
            circuit_half_open_probes=_int_env("CIRCUIT_HALF_OPEN_PROBES", 1),
            worker_count=_int_env("WORKER_COUNT", 1),
            job_lease_seconds=_int_env("JOB_LEASE_SECONDS", 60),
            heartbeat_interval_seconds=_int_env("HEARTBEAT_INTERVAL_SECONDS", 20),
            reaper_poll_interval_seconds=_int_env("REAPER_POLL_INTERVAL_SECONDS", 10),
            max_job_attempts=_int_env("MAX_JOB_ATTEMPTS", 3),
            graceful_shutdown_seconds=_int_env("GRACEFUL_SHUTDOWN_SECONDS", 30),
            claim_batch_size=_int_env("CLAIM_BATCH_SIZE", slot_pool_size),
        )


@dataclass(frozen=True)
class KafkaSettings:
    """Kafka order-snapshot ingestion configuration."""

    enabled: bool = False
    bootstrap_servers: str = "127.0.0.1:9092"
    topic: str = "order.snapshot.v1"
    group_id: str = "cogniflow-order-ingestion-v1"
    enable_auto_commit: bool = False
    poll_records: int = 100
    queue_capacity: int = 1000
    processor_concurrency: int = 4
    microbatch_size: int = 250
    microbatch_flush_timeout_ms: int = 100
    pause_high_watermark: int = 800
    resume_low_watermark: int = 400
    batch_deadline_seconds: int = 300
    outbox_poll_interval_seconds: int = 1
    reaper_poll_interval_seconds: int = 60

    def __post_init__(self) -> None:
        positive_fields = (
            ("poll records", self.poll_records),
            ("queue capacity", self.queue_capacity),
            ("processor concurrency", self.processor_concurrency),
            ("microbatch size", self.microbatch_size),
            ("microbatch flush timeout", self.microbatch_flush_timeout_ms),
            ("pause high watermark", self.pause_high_watermark),
            ("batch deadline", self.batch_deadline_seconds),
            ("outbox poll interval", self.outbox_poll_interval_seconds),
            ("reaper poll interval", self.reaper_poll_interval_seconds),
        )
        if any(value <= 0 for _, value in positive_fields):
            raise ValueError("Kafka capacities and intervals must be positive")
        if not 0 <= self.resume_low_watermark < self.pause_high_watermark:
            raise ValueError("Kafka resume watermark must be below pause watermark")
        if self.pause_high_watermark > self.queue_capacity:
            raise ValueError("Kafka pause watermark cannot exceed queue capacity")

    @classmethod
    def from_env(cls) -> "KafkaSettings":
        return cls(
            enabled=_bool_env("KAFKA_ENABLED", False),
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topic=os.getenv("KAFKA_ORDER_TOPIC", "order.snapshot.v1"),
            group_id=os.getenv("KAFKA_ORDER_GROUP_ID", "cogniflow-order-ingestion-v1"),
            poll_records=_int_env("KAFKA_POLL_RECORDS", 100),
            queue_capacity=_int_env("KAFKA_QUEUE_CAPACITY", 1000),
            processor_concurrency=_int_env("KAFKA_PROCESSOR_CONCURRENCY", 4),
            microbatch_size=_int_env("KAFKA_MICROBATCH_SIZE", 250),
            microbatch_flush_timeout_ms=_int_env(
                "KAFKA_MICROBATCH_FLUSH_TIMEOUT_MS", 100
            ),
            pause_high_watermark=_int_env("KAFKA_PAUSE_HIGH_WATERMARK", 800),
            resume_low_watermark=_int_env("KAFKA_RESUME_LOW_WATERMARK", 400),
            batch_deadline_seconds=_int_env("KAFKA_BATCH_DEADLINE_SECONDS", 300),
            outbox_poll_interval_seconds=_int_env("KAFKA_OUTBOX_POLL_INTERVAL_SECONDS", 1),
            reaper_poll_interval_seconds=_int_env("KAFKA_REAPER_POLL_INTERVAL_SECONDS", 60),
        )


@dataclass(frozen=True)
class RedisSettings:
    """Redis L2 缓存配置(M6). enabled=False → 全程直查 PG(一键回退)."""
    url: str = "redis://127.0.0.1:6379/0"
    enabled: bool = True
    socket_timeout_seconds: float = 1.0
    l1_ttl_seconds: int = 5                       # 复用现有 TemplateCache/LeafConfigCache 的 5s L1
    template_version_ttl_seconds: int = 86400    # code:version 不可变内容, 长 TTL, 无需失效
    active_pointer_ttl_seconds: int = 30         # active 指针会切, 短 TTL + 发版删 key
    prompt_variant_ttl_seconds: int = 60
    leaf_static_ttl_seconds: int = 300

    @classmethod
    def from_env(cls) -> "RedisSettings":
        return cls(
            url=os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0"),
            enabled=_bool_env("REDIS_ENABLED", True),
            socket_timeout_seconds=_float_env("REDIS_SOCKET_TIMEOUT_SECONDS", 1.0),
            l1_ttl_seconds=_int_env("REDIS_L1_TTL_SECONDS", 5),
            template_version_ttl_seconds=_int_env("REDIS_TEMPLATE_VERSION_TTL_SECONDS", 86400),
            active_pointer_ttl_seconds=_int_env("REDIS_ACTIVE_POINTER_TTL_SECONDS", 30),
            prompt_variant_ttl_seconds=_int_env("REDIS_PROMPT_VARIANT_TTL_SECONDS", 60),
            leaf_static_ttl_seconds=_int_env("REDIS_LEAF_STATIC_TTL_SECONDS", 300),
        )


@dataclass(frozen=True)
class ConnectionBudgetSettings:
    max_connections: int = 100
    reserved_connections: int = 10
    api_processes: int = 1
    worker_processes: int = 1

    def __post_init__(self) -> None:
        if self.max_connections < 1 or self.reserved_connections < 0:
            raise ValueError("connection budget limits are invalid")
        if self.api_processes < 1 or self.worker_processes < 1:
            raise ValueError("connection budget process counts must be positive")
        if self.reserved_connections >= self.max_connections:
            raise ValueError("connection budget reserve must be below max connections")

    @classmethod
    def from_env(cls) -> "ConnectionBudgetSettings":
        return cls(
            max_connections=_int_env("POSTGRES_MAX_CONNECTIONS", 100),
            reserved_connections=_int_env("POSTGRES_RESERVED_CONNECTIONS", 10),
            api_processes=_int_env("API_PROCESS_COUNT", 1),
            worker_processes=_int_env("WORKER_COUNT", 1),
        )


@dataclass(frozen=True)
class Settings:
    server: ServerSettings
    ops_database: DatabaseSettings
    auth_database: DatabaseSettings
    guardrail_database: DatabaseSettings
    logs_database: DatabaseSettings
    auth: AuthSettings
    engine: EngineSettings
    connection_budget: ConnectionBudgetSettings = field(default_factory=ConnectionBudgetSettings)
    redis: RedisSettings = field(default_factory=RedisSettings)
    kafka: KafkaSettings = field(default_factory=KafkaSettings)

    @classmethod
    def from_env(cls) -> "Settings":
        _load_env()
        return cls(
            server=ServerSettings.from_env(),
            ops_database=DatabaseSettings.from_env("OPS"),
            auth_database=DatabaseSettings.from_env("AUTH"),
            guardrail_database=DatabaseSettings.from_env("GUARDRAIL"),
            logs_database=DatabaseSettings.from_env("LOGS"),
            auth=AuthSettings.from_env(),
            engine=EngineSettings.from_env(),
            connection_budget=ConnectionBudgetSettings.from_env(),
            redis=RedisSettings.from_env(),
            kafka=KafkaSettings.from_env(),
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings.from_env()


__all__ = [
    "ServerSettings",
    "DatabaseSettings",
    "JWTSettings",
    "PasswordSettings",
    "RateLimitSettings",
    "AuthSettings",
    "EngineSettings",
    "KafkaSettings",
    "RedisSettings",
    "ConnectionBudgetSettings",
    "Settings",
    "get_settings",
]
