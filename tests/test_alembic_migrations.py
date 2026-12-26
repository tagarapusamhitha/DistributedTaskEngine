from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, create_engine, inspect, text

from app.config import ROOT_DIR


def test_alembic_upgrade_is_repeatable_and_preserves_legacy_rows(
    tmp_path: Path,
) -> None:
    database_path = tmp_path / "legacy-alembic.db"
    engine = create_engine(URL.create("sqlite", database=str(database_path)))
    task_id = "00000000-0000-0000-0000-000000000091"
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
        connection.execute(
            text(
                "INSERT INTO tasks (task_id, name, status, priority, retry_count) "
                "VALUES (:id, 'Existing row', 'pending', 'high', 2)"
            ),
            {"id": task_id},
        )
        connection.execute(
            text(
                "CREATE TABLE idempotency_records ("
                "idempotency_key VARCHAR(255) PRIMARY KEY, "
                "payload_hash VARCHAR(64) NOT NULL, task_id VARCHAR(36) NOT NULL)"
            )
        )
        connection.execute(
            text(
                "INSERT INTO idempotency_records "
                "(idempotency_key, payload_hash, task_id) "
                "VALUES ('keep-key', :hash, :id)"
            ),
            {"hash": "a" * 64, "id": task_id},
        )

    config = Config(str(ROOT_DIR / "alembic.ini"))
    with engine.connect() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
        command.upgrade(config, "head")

    with engine.connect() as connection:
        task = connection.execute(
            text(
                "SELECT name, retry_count, scheduled_at, enqueued_at "
                "FROM tasks WHERE task_id = :id"
            ),
            {"id": task_id},
        ).one()
        key = connection.execute(
            text(
                "SELECT task_id FROM idempotency_records "
                "WHERE idempotency_key = 'keep-key'"
            )
        ).scalar_one()
        version = connection.execute(
            text("SELECT version_num FROM alembic_version")
        ).scalar_one()

    assert tuple(task) == ("Existing row", 2, None, None)
    assert key == task_id
    assert version == "0001_initial_deployment_schema"
    assert {"task_executions", "workers", "task_creation_events"} <= set(
        inspect(engine).get_table_names()
    )
    engine.dispose()
