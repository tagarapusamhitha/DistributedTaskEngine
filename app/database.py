from collections.abc import Generator
import re

from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine, event, exists, inspect, insert, select
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection, URL, make_url
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker
from sqlalchemy.pool import QueuePool, StaticPool

from app.config import ROOT_DIR, Settings, settings


DATABASE_PATH = ROOT_DIR / "tasks.db"
DATABASE_URL = make_url(settings.database_url)


def _engine_options(
    database_url: URL,
    config: Settings,
) -> dict[str, object]:
    options: dict[str, object] = {
        "pool_pre_ping": True,
        "pool_recycle": config.database_pool_recycle_seconds,
    }
    if database_url.get_backend_name() == "sqlite":
        options["connect_args"] = {
            "check_same_thread": False,
            "timeout": config.sqlite_busy_timeout_ms / 1000,
        }
        if database_url.database in (None, "", ":memory:"):
            options["poolclass"] = StaticPool
        else:
            options["poolclass"] = QueuePool
            options["pool_timeout"] = config.database_pool_timeout_seconds
        return options

    options.update(
        {
            "poolclass": QueuePool,
            "pool_size": config.database_pool_size,
            "max_overflow": config.database_max_overflow,
            "pool_timeout": config.database_pool_timeout_seconds,
        }
    )
    return options


def create_database_engine(
    database_url: str | URL,
    config: Settings = settings,
) -> Engine:
    parsed_url = make_url(database_url)
    return create_engine(parsed_url, **_engine_options(parsed_url, config))


engine = create_database_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


if DATABASE_URL.get_backend_name() == "sqlite":
    @event.listens_for(engine, "connect")
    def _set_sqlite_busy_timeout(
        dbapi_connection: object,
        _: object,
    ) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"PRAGMA busy_timeout={settings.sqlite_busy_timeout_ms}")
        finally:
            cursor.close()


class Base(DeclarativeBase):
    pass


def _insert_for_connection(connection: Connection, table: object):
    if connection.dialect.name == "sqlite":
        return sqlite_insert(table)
    if connection.dialect.name == "postgresql":
        return postgresql_insert(table)
    raise RuntimeError(
        f"Schema migration does not support dialect {connection.dialect.name}"
    )


def insert_for_dialect(bind: Connection | Session, table: object):
    dialect = bind.dialect if isinstance(bind, Connection) else bind.get_bind().dialect
    if dialect.name == "sqlite":
        return sqlite_insert(table)
    if dialect.name == "postgresql":
        return postgresql_insert(table)
    raise RuntimeError(f"Upserts do not support dialect {dialect.name}")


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


def upgrade_schema(connection: Connection) -> None:
    from app import models  # noqa: F401

    Base.metadata.create_all(bind=connection)
    inspector = inspect(connection)
    if not inspector.has_table("tasks"):
        raise RuntimeError("Task table was not created by the schema migration")

    task_columns = {
        column["name"] for column in inspector.get_columns("tasks")
    }
    if connection.dialect.name == "sqlite":
        if "scheduled_at" not in task_columns:
            connection.exec_driver_sql(
                "ALTER TABLE tasks ADD COLUMN scheduled_at DATETIME"
            )
        if "enqueued_at" not in task_columns:
            connection.exec_driver_sql(
                "ALTER TABLE tasks ADD COLUMN enqueued_at DATETIME"
            )
        _migrate_cancelled_status(connection)
    elif connection.dialect.name == "postgresql":
        if "scheduled_at" not in task_columns:
            connection.exec_driver_sql(
                "ALTER TABLE tasks ADD COLUMN scheduled_at TIMESTAMP WITH TIME ZONE"
            )
        if "enqueued_at" not in task_columns:
            connection.exec_driver_sql(
                "ALTER TABLE tasks ADD COLUMN enqueued_at TIMESTAMP WITH TIME ZONE"
            )

    inspector = inspect(connection)
    dead_letter_columns = {
        column["name"]
        for column in inspector.get_columns("dead_letter_tasks")
    }
    if "redrive_count" not in dead_letter_columns:
        connection.exec_driver_sql(
            "ALTER TABLE dead_letter_tasks "
            "ADD COLUMN redrive_count INTEGER NOT NULL DEFAULT 0"
        )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS "
        "ix_dead_letter_tasks_resolved_failed_at "
        "ON dead_letter_tasks (resolved_at, failed_at)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_tasks_status_scheduled_at "
        "ON tasks (status, scheduled_at)"
    )

    from app.models import Task, TaskCreationEvent

    missing_events = select(Task.task_id, Task.created_at).where(
        ~exists(
            select(TaskCreationEvent.task_id).where(
                TaskCreationEvent.task_id == Task.task_id
            )
        )
    )
    connection.execute(
        insert(TaskCreationEvent).from_select(
            ["task_id", "created_at"],
            missing_events,
        )
    )


def migrate_database(target_engine: Engine = engine) -> None:
    with target_engine.begin() as connection:
        upgrade_schema(connection)


def upgrade_database(target_engine: Engine = engine) -> None:
    alembic_config = Config(str(ROOT_DIR / "alembic.ini"))
    alembic_config.set_main_option(
        "sqlalchemy.url",
        settings.database_url.replace("%", "%%"),
    )
    with target_engine.connect() as connection:
        alembic_config.attributes["connection"] = connection
        command.upgrade(alembic_config, "head")


def get_db() -> Generator[Session, None, None]:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
