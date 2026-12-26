import pytest

from app.config import Settings


def test_development_settings_keep_sqlite_and_auto_migration_defaults() -> None:
    config = Settings.from_environment({"APP_ENV": "development"})

    assert config.database_url.startswith("sqlite:///")
    assert config.auto_migrate is True
    assert config.api_docs_enabled is True
    assert config.redis_url == "redis://localhost:6379/0"


def test_zero_database_pool_overflow_is_supported() -> None:
    config = Settings.from_environment(
        {
            "APP_ENV": "development",
            "DATABASE_MAX_OVERFLOW": "0",
        }
    )

    assert config.database_max_overflow == 0


def test_stale_task_timeout_must_exceed_worker_heartbeat_interval() -> None:
    with pytest.raises(ValueError, match="must be greater than"):
        Settings.from_environment(
            {
                "APP_ENV": "test",
                "WORKER_HEARTBEAT_INTERVAL_SECONDS": "10",
                "WORKER_STALE_TASK_TIMEOUT_SECONDS": "10",
            }
        )


def test_production_requires_postgresql_redis_and_explicit_migration_policy() -> None:
    with pytest.raises(ValueError, match="DATABASE_URL is required"):
        Settings.from_environment({"APP_ENV": "production"})

    with pytest.raises(ValueError, match="PostgreSQL"):
        Settings.from_environment(
            {
                "APP_ENV": "production",
                "DATABASE_URL": "sqlite:///./tasks.db",
                "REDIS_URL": "redis://redis:6379/0",
            }
        )

    production = Settings.from_environment(
        {
            "APP_ENV": "production",
            "DATABASE_URL": "postgresql://user:password@database:5432/tasks",
            "REDIS_URL": "rediss://:password@redis:6379/0",
        }
    )
    assert production.database_url.startswith("postgresql+psycopg://")
    assert production.auto_migrate is False
    assert production.api_docs_enabled is False


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("DATABASE_POOL_SIZE", "0"),
        ("WORKER_POLL_INTERVAL_SECONDS", "nan"),
        ("AUTO_MIGRATE", "sometimes"),
        ("APP_ENV", "staging"),
    ],
)
def test_invalid_configuration_fails_explicitly(name: str, value: str) -> None:
    with pytest.raises(ValueError):
        Settings.from_environment({"APP_ENV": "development", name: value})
