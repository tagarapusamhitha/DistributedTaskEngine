from dataclasses import dataclass
import logging
import math
import os
from pathlib import Path
from typing import Mapping
from urllib.parse import urlsplit

from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_DIR / ".env")

LOG_LEVEL_ENV = "LOG_LEVEL"
WORKER_HEARTBEAT_INTERVAL_ENV = "WORKER_HEARTBEAT_INTERVAL_SECONDS"
WORKER_OFFLINE_TIMEOUT_ENV = "WORKER_OFFLINE_TIMEOUT_SECONDS"


def _positive_float(
    values: Mapping[str, str],
    name: str,
    default: float,
) -> float:
    raw_value = values.get(name)
    try:
        value = default if raw_value is None else float(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive finite number") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return value


def _positive_int(
    values: Mapping[str, str],
    name: str,
    default: int,
) -> int:
    raw_value = values.get(name)
    try:
        value = default if raw_value is None else int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _nonnegative_int(
    values: Mapping[str, str],
    name: str,
    default: int,
) -> int:
    raw_value = values.get(name)
    try:
        value = default if raw_value is None else int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a non-negative integer") from exc
    if value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return value


def _boolean(values: Mapping[str, str], name: str, default: bool) -> bool:
    raw_value = values.get(name)
    if raw_value is None:
        return default
    normalized = raw_value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean")


@dataclass(frozen=True)
class Settings:
    app_env: str
    log_level: int
    database_url: str
    database_pool_size: int
    database_max_overflow: int
    database_pool_timeout_seconds: float
    database_pool_recycle_seconds: int
    sqlite_busy_timeout_ms: int
    redis_url: str
    redis_connect_timeout_seconds: float
    redis_socket_timeout_seconds: float
    redis_health_check_interval_seconds: int
    redis_max_connections: int
    worker_heartbeat_interval_seconds: float
    worker_offline_timeout_seconds: float
    worker_stale_task_timeout_seconds: float
    worker_poll_interval_seconds: float
    worker_shutdown_grace_seconds: float
    task_processing_delay_seconds: float
    worker_id: str | None
    worker_version: str | None
    scheduler_poll_interval_seconds: float
    scheduler_batch_size: int
    enqueued_task_stale_timeout_seconds: float
    api_host: str
    api_port: int
    api_workers: int
    cors_allowed_origins: tuple[str, ...]
    api_docs_enabled: bool
    auto_migrate: bool

    @classmethod
    def from_environment(
        cls,
        values: Mapping[str, str] | None = None,
    ) -> "Settings":
        source = os.environ if values is None else values
        environment = source.get("APP_ENV", "development").strip().lower()
        if environment not in {"development", "test", "production"}:
            raise ValueError("APP_ENV must be development, test, or production")

        log_name = source.get(LOG_LEVEL_ENV, "INFO").strip().upper()
        log_level = getattr(logging, log_name, None)
        if not isinstance(log_level, int):
            raise ValueError(f"{LOG_LEVEL_ENV} must be a valid logging level")

        configured_database_url = source.get("DATABASE_URL", "").strip()
        if environment == "production":
            if not configured_database_url:
                raise ValueError("DATABASE_URL is required in production")
            if not configured_database_url.startswith(
                ("postgresql://", "postgresql+psycopg://")
            ):
                raise ValueError(
                    "Production DATABASE_URL must use PostgreSQL with psycopg"
                )
            if not source.get("REDIS_URL", "").strip():
                raise ValueError("REDIS_URL is required in production")
        database_url = configured_database_url or (
            "sqlite:///" + str(ROOT_DIR / "tasks.db").replace("\\", "/")
        )
        if database_url.startswith("postgresql://"):
            database_url = database_url.replace(
                "postgresql://",
                "postgresql+psycopg://",
                1,
            )

        redis_url = source.get("REDIS_URL", "redis://localhost:6379/0").strip()
        redis_parts = urlsplit(redis_url)
        if redis_parts.scheme not in {"redis", "rediss", "unix"}:
            raise ValueError("REDIS_URL must use redis, rediss, or unix")

        default_auto_migrate = environment != "production"
        origins = tuple(
            origin.strip()
            for origin in source.get("CORS_ALLOWED_ORIGINS", "").split(",")
            if origin.strip()
        )
        settings = cls(
            app_env=environment,
            log_level=log_level,
            database_url=database_url,
            database_pool_size=_positive_int(source, "DATABASE_POOL_SIZE", 5),
            database_max_overflow=_nonnegative_int(
                source,
                "DATABASE_MAX_OVERFLOW",
                10,
            ),
            database_pool_timeout_seconds=_positive_float(
                source,
                "DATABASE_POOL_TIMEOUT_SECONDS",
                30.0,
            ),
            database_pool_recycle_seconds=_positive_int(
                source,
                "DATABASE_POOL_RECYCLE_SECONDS",
                1800,
            ),
            sqlite_busy_timeout_ms=_positive_int(
                source,
                "SQLITE_BUSY_TIMEOUT_MS",
                5000,
            ),
            redis_url=redis_url,
            redis_connect_timeout_seconds=_positive_float(
                source,
                "REDIS_CONNECT_TIMEOUT_SECONDS",
                5.0,
            ),
            redis_socket_timeout_seconds=_positive_float(
                source,
                "REDIS_SOCKET_TIMEOUT_SECONDS",
                15.0,
            ),
            redis_health_check_interval_seconds=_positive_int(
                source,
                "REDIS_HEALTH_CHECK_INTERVAL_SECONDS",
                30,
            ),
            redis_max_connections=_positive_int(
                source,
                "REDIS_MAX_CONNECTIONS",
                100,
            ),
            worker_heartbeat_interval_seconds=_positive_float(
                source,
                WORKER_HEARTBEAT_INTERVAL_ENV,
                10.0,
            ),
            worker_offline_timeout_seconds=_positive_float(
                source,
                WORKER_OFFLINE_TIMEOUT_ENV,
                30.0,
            ),
            worker_stale_task_timeout_seconds=_positive_float(
                source,
                "WORKER_STALE_TASK_TIMEOUT_SECONDS",
                300.0,
            ),
            worker_poll_interval_seconds=_positive_float(
                source,
                "WORKER_POLL_INTERVAL_SECONDS",
                1.0,
            ),
            worker_shutdown_grace_seconds=_positive_float(
                source,
                "WORKER_SHUTDOWN_GRACE_SECONDS",
                30.0,
            ),
            task_processing_delay_seconds=_positive_float(
                source,
                "TASK_PROCESSING_DELAY_SECONDS",
                3.0,
            ),
            worker_id=source.get("WORKER_ID") or None,
            worker_version=source.get("WORKER_VERSION") or None,
            scheduler_poll_interval_seconds=_positive_float(
                source,
                "SCHEDULER_POLL_INTERVAL_SECONDS",
                1.0,
            ),
            scheduler_batch_size=_positive_int(
                source,
                "SCHEDULER_BATCH_SIZE",
                100,
            ),
            enqueued_task_stale_timeout_seconds=_positive_float(
                source,
                "ENQUEUED_TASK_STALE_TIMEOUT_SECONDS",
                60.0,
            ),
            api_host=source.get("API_HOST", "127.0.0.1").strip(),
            api_port=_positive_int(source, "API_PORT", 8000),
            api_workers=_positive_int(source, "API_WORKERS", 2),
            cors_allowed_origins=origins,
            api_docs_enabled=_boolean(
                source,
                "API_DOCS_ENABLED",
                environment != "production",
            ),
            auto_migrate=_boolean(source, "AUTO_MIGRATE", default_auto_migrate),
        )
        if environment == "production" and settings.auto_migrate:
            raise ValueError("AUTO_MIGRATE must be false in production")
        if (
            settings.worker_stale_task_timeout_seconds
            <= settings.worker_heartbeat_interval_seconds
        ):
            raise ValueError(
                "WORKER_STALE_TASK_TIMEOUT_SECONDS must be greater than "
                "WORKER_HEARTBEAT_INTERVAL_SECONDS"
            )
        if "*" in settings.cors_allowed_origins:
            raise ValueError(
                "CORS_ALLOWED_ORIGINS cannot include '*' when credentials may be used"
            )
        return settings


def get_settings() -> Settings:
    return Settings.from_environment()


settings = get_settings()


def configured_log_level() -> int:
    return get_settings().log_level


def positive_float_setting(name: str, default: float) -> float:
    return _positive_float(os.environ, name, default)


def worker_heartbeat_interval() -> float:
    return get_settings().worker_heartbeat_interval_seconds


def worker_offline_timeout() -> float:
    return get_settings().worker_offline_timeout_seconds
