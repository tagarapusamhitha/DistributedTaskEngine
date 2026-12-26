from collections.abc import Generator
from pathlib import Path
import re

from sqlalchemy import Engine, URL, create_engine, inspect
from sqlalchemy.engine import Connection
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker


DATABASE_PATH = Path(__file__).resolve().parent.parent / "tasks.db"
DATABASE_URL = URL.create("sqlite", database=str(DATABASE_PATH))

engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False},
)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


def _migrate_cancelled_status(connection: Connection) -> None:
    row = connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master "
        "WHERE type = 'table' AND name = 'tasks'"
    ).first()
    if row is None or row[0] is None:
        return

    table_sql = row[0]
    status_check = re.search(
        r"(CHECK\s*\(\s*status\s+IN\s*\()([^)]*)(\)\s*\))",
        table_sql,
        flags=re.IGNORECASE,
    )
    if status_check is None or re.search(
        r"""['"]cancelled['"]""",
        status_check.group(2),
        flags=re.IGNORECASE,
    ):
        return

    create_table_prefix = re.match(
        r'(?is)^CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?'
        r'(?:"tasks"|`tasks`|\[tasks\]|tasks)\s*',
        table_sql,
    )
    if create_table_prefix is None:
        raise RuntimeError("Cannot safely migrate the tasks table definition")

    migrated_table_sql = (
        table_sql[: status_check.start(2)]
        + status_check.group(2)
        + ", 'cancelled'"
        + table_sql[status_check.end(2) :]
    )
    migration_table_name = "tasks__cancelled_migration"
    if inspect(connection).has_table(migration_table_name):
        raise RuntimeError(
            f"Temporary migration table {migration_table_name} already exists"
        )

    migrated_table_sql = (
        f"CREATE TABLE {migration_table_name} "
        + migrated_table_sql[create_table_prefix.end() :]
    )
    dependent_foreign_keys = connection.exec_driver_sql(
        "SELECT name FROM sqlite_master "
        "WHERE type = 'table' AND name != 'tasks' "
        "AND upper(sql) LIKE '%REFERENCES TASKS%'"
    ).fetchall()
    if dependent_foreign_keys or connection.exec_driver_sql(
        "PRAGMA foreign_key_list(tasks)"
    ).fetchall():
        raise RuntimeError(
            "Cannot safely rebuild tasks while foreign-key relationships exist"
        )

    schema_objects = connection.exec_driver_sql(
        "SELECT type, sql FROM sqlite_master "
        "WHERE tbl_name = 'tasks' AND type IN ('index', 'trigger') "
        "AND sql IS NOT NULL ORDER BY type, name"
    ).fetchall()
    columns = [
        connection.dialect.identifier_preparer.quote(column[1])
        for column in connection.exec_driver_sql(
            "PRAGMA table_info(tasks)"
        ).fetchall()
    ]
    if not columns:
        raise RuntimeError("Cannot migrate tasks table without columns")

    original_count = connection.exec_driver_sql(
        "SELECT COUNT(*) FROM tasks"
    ).scalar_one()
    column_list = ", ".join(columns)
    connection.exec_driver_sql(migrated_table_sql)
    connection.exec_driver_sql(
        f"INSERT INTO {migration_table_name} ({column_list}) "
        f"SELECT {column_list} FROM tasks"
    )
    copied_count = connection.exec_driver_sql(
        f"SELECT COUNT(*) FROM {migration_table_name}"
    ).scalar_one()
    if copied_count != original_count:
        raise RuntimeError(
            f"Task row count changed during migration: "
            f"{original_count} to {copied_count}"
        )

    connection.exec_driver_sql("DROP TABLE tasks")
    connection.exec_driver_sql(
        f"ALTER TABLE {migration_table_name} RENAME TO tasks"
    )
    for _, sql in schema_objects:
        connection.exec_driver_sql(sql)


def migrate_database(target_engine: Engine = engine) -> None:
    with target_engine.begin() as connection:
        inspector = inspect(connection)
        if inspector.has_table("tasks"):
            columns = {
                column["name"] for column in inspector.get_columns("tasks")
            }
            if "scheduled_at" not in columns:
                connection.exec_driver_sql(
                    "ALTER TABLE tasks ADD COLUMN scheduled_at DATETIME"
                )
            if "enqueued_at" not in columns:
                connection.exec_driver_sql(
                    "ALTER TABLE tasks ADD COLUMN enqueued_at DATETIME"
                )
            _migrate_cancelled_status(connection)

        connection.exec_driver_sql(
            """
            CREATE TABLE IF NOT EXISTS idempotency_records (
                idempotency_key VARCHAR(255) NOT NULL PRIMARY KEY,
                payload_hash VARCHAR(64) NOT NULL,
                task_id VARCHAR(36) NOT NULL,
                created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        connection.exec_driver_sql(
            """
            CREATE TABLE IF NOT EXISTS dead_letter_tasks (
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
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS "
            "ix_dead_letter_tasks_resolved_failed_at "
            "ON dead_letter_tasks (resolved_at, failed_at)"
        )
        dead_letter_columns = {
            column["name"]
            for column in inspect(connection).get_columns("dead_letter_tasks")
        }
        if "redrive_count" not in dead_letter_columns:
            connection.exec_driver_sql(
                "ALTER TABLE dead_letter_tasks "
                "ADD COLUMN redrive_count INTEGER NOT NULL DEFAULT 0"
            )

        connection.exec_driver_sql(
            """
            CREATE TABLE IF NOT EXISTS task_creation_events (
                task_id VARCHAR(36) NOT NULL PRIMARY KEY,
                created_at DATETIME NOT NULL
            )
            """
        )
        if inspect(connection).has_table("tasks"):
            connection.exec_driver_sql(
                "INSERT OR IGNORE INTO task_creation_events (task_id, created_at) "
                "SELECT task_id, created_at FROM tasks"
            )
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS ix_task_creation_events_created_at "
            "ON task_creation_events (created_at)"
        )

        connection.exec_driver_sql(
            """
            CREATE TABLE IF NOT EXISTS task_executions (
                execution_id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id VARCHAR(36) NOT NULL,
                worker_id VARCHAR(255) NOT NULL,
                started_at DATETIME NOT NULL,
                finished_at DATETIME,
                duration_ms FLOAT,
                outcome VARCHAR(20) NOT NULL DEFAULT 'running',
                retry_attempt BOOLEAN NOT NULL DEFAULT 0,
                error_category VARCHAR(200),
                CONSTRAINT check_task_execution_outcome
                    CHECK (outcome IN ('running', 'succeeded', 'failed', 'interrupted'))
            )
            """
        )
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS ix_task_executions_task_started "
            "ON task_executions (task_id, started_at)"
        )
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS ix_task_executions_outcome_finished "
            "ON task_executions (outcome, finished_at)"
        )

        connection.exec_driver_sql(
            """
            CREATE TABLE IF NOT EXISTS workers (
                worker_id VARCHAR(255) NOT NULL PRIMARY KEY,
                host_name VARCHAR(255) NOT NULL,
                process_id INTEGER NOT NULL,
                worker_version VARCHAR(64),
                status VARCHAR(20) NOT NULL,
                started_at DATETIME NOT NULL,
                last_heartbeat_at DATETIME NOT NULL,
                current_task_id VARCHAR(36),
                completed_task_count INTEGER NOT NULL DEFAULT 0,
                failed_task_count INTEGER NOT NULL DEFAULT 0,
                total_processed_task_count INTEGER NOT NULL DEFAULT 0,
                CONSTRAINT check_worker_status
                    CHECK (status IN ('active', 'idle', 'offline'))
            )
            """
        )
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS ix_workers_status_heartbeat "
            "ON workers (status, last_heartbeat_at)"
        )
        if inspect(connection).has_table("tasks"):
            connection.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS ix_tasks_status_scheduled_at "
                "ON tasks (status, scheduled_at)"
            )


class Base(DeclarativeBase):
    pass


def get_db() -> Generator[Session, None, None]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
