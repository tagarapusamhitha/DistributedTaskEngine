from pathlib import Path

import pytest
from sqlalchemy import URL, create_engine, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import QueuePool, StaticPool

from app.config import Settings
from app.database import create_database_engine, migrate_database


def test_in_memory_sqlite_engine_uses_supported_static_pool_options() -> None:
    config = Settings.from_environment(
        {"APP_ENV": "test", "DATABASE_URL": "sqlite://"}
    )
    engine = create_database_engine(config.database_url, config)

    try:
        assert isinstance(engine.pool, StaticPool)
        with engine.connect() as connection:
            assert connection.execute(text("SELECT 1")).scalar_one() == 1
    finally:
        engine.dispose()


def test_sqlite_file_engine_retains_queue_pool_behavior(tmp_path: Path) -> None:
    config = Settings.from_environment({"APP_ENV": "test"})
    database_url = URL.create("sqlite", database=str(tmp_path / "development.db"))
    engine = create_database_engine(database_url, config)

    try:
        assert isinstance(engine.pool, QueuePool)
        assert engine.pool._timeout == config.database_pool_timeout_seconds
        with engine.connect() as connection:
            assert connection.execute(text("SELECT 1")).scalar_one() == 1
    finally:
        engine.dispose()


def test_postgresql_engine_retains_configured_queue_pool_options() -> None:
    config = Settings.from_environment(
        {
            "APP_ENV": "test",
            "DATABASE_URL": (
                "postgresql+psycopg://test:test@localhost:5432/distributed_tasks"
            ),
            "DATABASE_POOL_SIZE": "7",
            "DATABASE_MAX_OVERFLOW": "3",
            "DATABASE_POOL_TIMEOUT_SECONDS": "17",
            "DATABASE_POOL_RECYCLE_SECONDS": "321",
        }
    )
    engine = create_database_engine(config.database_url, config)

    try:
        pool = engine.pool
        assert isinstance(pool, QueuePool)
        assert pool.size() == 7
        assert pool._max_overflow == 3
        assert pool._timeout == 17
        assert pool._recycle == 321
        assert pool._pre_ping is True
    finally:
        engine.dispose()


def test_sqlite_migration_adds_schedule_fields_without_losing_data(
    tmp_path: Path,
) -> None:
    engine = create_engine(URL.create("sqlite", database=str(tmp_path / "old.db")))
    task_id = "00000000-0000-0000-0000-000000000001"

    with engine.begin() as connection:
        connection.exec_driver_sql(
            """
            CREATE TABLE tasks (
                task_id VARCHAR(36) NOT NULL PRIMARY KEY,
                name VARCHAR(200) NOT NULL,
                description VARCHAR(2000),
                status VARCHAR(20) NOT NULL,
                priority VARCHAR(20) NOT NULL,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                retry_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                last_error TEXT,
                CONSTRAINT check_task_status
                    CHECK (status IN ('pending', 'in_progress', 'completed', 'failed')),
                CONSTRAINT check_task_priority
                    CHECK (priority IN ('low', 'medium', 'high'))
            )
            """
        )
        connection.exec_driver_sql(
            "CREATE INDEX ix_tasks_priority ON tasks (priority)"
        )
        connection.execute(
            text(
                "INSERT INTO tasks "
                "(task_id, name, status, priority, retry_count, max_retries) "
                "VALUES (:task_id, :name, :status, :priority, :retry_count, :max_retries)"
            ),
            {
                "task_id": task_id,
                "name": "Existing task",
                "status": "pending",
                "priority": "high",
                "retry_count": 2,
                "max_retries": 3,
            },
        )

    migrate_database(engine)
    migrate_database(engine)

    with engine.connect() as connection:
        columns = {column["name"] for column in inspect(connection).get_columns("tasks")}
        indexes = {
            index["name"] for index in inspect(connection).get_indexes("tasks")
        }
        idempotency_primary_key = inspect(connection).get_pk_constraint(
            "idempotency_records"
        )
        dead_letter_primary_key = inspect(connection).get_pk_constraint(
            "dead_letter_tasks"
        )
        dead_letter_indexes = {
            index["name"]
            for index in inspect(connection).get_indexes("dead_letter_tasks")
        }
        monitoring_tables = set(inspect(connection).get_table_names())
        table_sql = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'tasks'"
        ).scalar_one()
        task = connection.execute(
            text(
                "SELECT name, status, priority, retry_count, max_retries, "
                "scheduled_at, enqueued_at FROM tasks WHERE task_id = :task_id"
            ),
            {"task_id": task_id},
        ).one()

    assert {"scheduled_at", "enqueued_at"} <= columns
    assert "cancelled" in table_sql
    assert "check_task_priority" in table_sql
    assert "ix_tasks_priority" in indexes
    assert idempotency_primary_key["constrained_columns"] == ["idempotency_key"]
    assert dead_letter_primary_key["constrained_columns"] == ["task_id"]
    assert "ix_dead_letter_tasks_resolved_failed_at" in dead_letter_indexes
    assert {
        "task_creation_events",
        "task_executions",
        "workers",
    } <= monitoring_tables
    assert tuple(task) == ("Existing task", "pending", "high", 2, 3, None, None)
    with engine.connect() as connection:
        creation_event = connection.execute(
            text(
                "SELECT task_id FROM task_creation_events WHERE task_id = :task_id"
            ),
            {"task_id": task_id},
        ).scalar_one()
    assert creation_event == task_id

    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO idempotency_records "
                "(idempotency_key, payload_hash, task_id) "
                "VALUES (:key, :payload_hash, :task_id)"
            ),
            {
                "key": "preserved-key",
                "payload_hash": "a" * 64,
                "task_id": task_id,
            },
        )
    migrate_database(engine)

    with engine.connect() as connection:
        preserved_record = connection.execute(
            text(
                "SELECT idempotency_key, payload_hash, task_id "
                "FROM idempotency_records WHERE idempotency_key = :key"
            ),
            {"key": "preserved-key"},
        ).one()
    assert tuple(preserved_record) == ("preserved-key", "a" * 64, task_id)

    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO dead_letter_tasks "
                "(task_id, name, priority, original_created_at, max_retries, "
                "retry_count, last_error, first_failed_at, failed_at) "
                "VALUES (:task_id, :name, :priority, CURRENT_TIMESTAMP, "
                "3, 4, :error, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
            ),
            {
                "task_id": task_id,
                "name": "Existing task",
                "priority": "high",
                "error": "final failure",
            },
        )
    migrate_database(engine)

    with engine.connect() as connection:
        preserved_dead_letter = connection.execute(
            text(
                "SELECT task_id, name, priority, retry_count, last_error "
                "FROM dead_letter_tasks WHERE task_id = :task_id"
            ),
            {"task_id": task_id},
        ).one()
    assert tuple(preserved_dead_letter) == (
        task_id,
        "Existing task",
        "high",
        4,
        "final failure",
    )

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO dead_letter_tasks "
                    "(task_id, name, priority, original_created_at, max_retries, "
                    "retry_count, last_error, first_failed_at, failed_at) "
                    "VALUES (:task_id, :name, :priority, CURRENT_TIMESTAMP, "
                    "3, 4, :error, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
                ),
                {
                    "task_id": task_id,
                    "name": "Duplicate",
                    "priority": "high",
                    "error": "duplicate",
                },
            )

    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO tasks (task_id, name, status, priority) "
                "VALUES (:task_id, :name, :status, :priority)"
            ),
            {
                "task_id": "00000000-0000-0000-0000-000000000002",
                "name": "Cancelled task",
                "status": "cancelled",
                "priority": "low",
            },
        )

    engine.dispose()


def test_cancel_status_migration_preserves_scheduled_values(tmp_path: Path) -> None:
    engine = create_engine(URL.create("sqlite", database=str(tmp_path / "scheduled.db")))
    task_id = "00000000-0000-0000-0000-000000000003"
    scheduled_at = "2099-01-01 09:00:00.000000"
    enqueued_at = "2099-01-01 09:00:01.000000"

    with engine.begin() as connection:
        connection.exec_driver_sql(
            """
            CREATE TABLE tasks (
                task_id VARCHAR(36) NOT NULL PRIMARY KEY,
                name VARCHAR(200) NOT NULL,
                description VARCHAR(2000),
                status VARCHAR(20) NOT NULL,
                priority VARCHAR(20) NOT NULL,
                scheduled_at DATETIME,
                enqueued_at DATETIME,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                retry_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                last_error TEXT,
                CONSTRAINT check_task_status
                    CHECK (status IN ('pending', 'in_progress', 'completed', 'failed')),
                CONSTRAINT check_task_priority
                    CHECK (priority IN ('low', 'medium', 'high'))
            )
            """
        )
        connection.execute(
            text(
                "INSERT INTO tasks "
                "(task_id, name, status, priority, scheduled_at, enqueued_at) "
                "VALUES (:task_id, :name, :status, :priority, :scheduled_at, :enqueued_at)"
            ),
            {
                "task_id": task_id,
                "name": "Scheduled task",
                "status": "pending",
                "priority": "medium",
                "scheduled_at": scheduled_at,
                "enqueued_at": enqueued_at,
            },
        )

    migrate_database(engine)

    with engine.connect() as connection:
        persisted_times = connection.execute(
            text(
                "SELECT scheduled_at, enqueued_at FROM tasks WHERE task_id = :task_id"
            ),
            {"task_id": task_id},
        ).one()

    assert tuple(persisted_times) == (scheduled_at, enqueued_at)
    engine.dispose()


def test_monitoring_migration_adds_redrive_counter_without_losing_dlq_history(
    tmp_path: Path,
) -> None:
    engine = create_engine(
        URL.create("sqlite", database=str(tmp_path / "old-dlq.db"))
    )
    task_id = "00000000-0000-0000-0000-000000000004"

    with engine.begin() as connection:
        connection.exec_driver_sql(
            """
            CREATE TABLE dead_letter_tasks (
                task_id VARCHAR(36) NOT NULL PRIMARY KEY,
                name VARCHAR(200) NOT NULL,
                description VARCHAR(2000),
                priority VARCHAR(20) NOT NULL,
                scheduled_at DATETIME,
                original_created_at DATETIME NOT NULL,
                max_retries INTEGER NOT NULL,
                retry_count INTEGER NOT NULL,
                last_error TEXT NOT NULL,
                first_failed_at DATETIME NOT NULL,
                failed_at DATETIME NOT NULL,
                failure_count INTEGER NOT NULL DEFAULT 1,
                resolved_at DATETIME
            )
            """
        )
        connection.execute(
            text(
                "INSERT INTO dead_letter_tasks "
                "(task_id, name, priority, original_created_at, max_retries, "
                "retry_count, last_error, first_failed_at, failed_at, failure_count) "
                "VALUES (:task_id, :name, :priority, CURRENT_TIMESTAMP, "
                "3, 4, :error, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 2)"
            ),
            {
                "task_id": task_id,
                "name": "Historical DLQ task",
                "priority": "high",
                "error": "preserve this history",
            },
        )

    migrate_database(engine)
    migrate_database(engine)

    with engine.connect() as connection:
        columns = {
            column["name"]
            for column in inspect(connection).get_columns("dead_letter_tasks")
        }
        task = connection.execute(
            text(
                "SELECT task_id, name, priority, retry_count, last_error, "
                "failure_count, redrive_count FROM dead_letter_tasks "
                "WHERE task_id = :task_id"
            ),
            {"task_id": task_id},
        ).one()

    assert "redrive_count" in columns
    assert tuple(task) == (
        task_id,
        "Historical DLQ task",
        "high",
        4,
        "preserve this history",
        2,
        0,
    )
    engine.dispose()
