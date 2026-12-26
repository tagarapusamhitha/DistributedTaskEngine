import json
import logging
import sys
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import RedisError
from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app import main as main_module, queue, scheduler, worker
from app.config import (
    LOG_LEVEL_ENV,
    WORKER_HEARTBEAT_INTERVAL_ENV,
    WORKER_OFFLINE_TIMEOUT_ENV,
    configured_log_level,
    worker_heartbeat_interval,
    worker_offline_timeout,
)
from app.database import Base, get_db
from app.logging_config import JsonLogFormatter, configure_logging
from app.main import app
from app.models import DeadLetterTask, Task, TaskExecution, WorkerRecord
from app.services import monitoring_service


class MonitoringRedis:
    def __init__(self) -> None:
        self.depths = {
            queue.HIGH_PRIORITY_QUEUE: 3,
            queue.MEDIUM_PRIORITY_QUEUE: 2,
            queue.LOW_PRIORITY_QUEUE: 1,
        }
        self.fail = False
        self.calls: list[tuple[str, str | None]] = []

    def ping(self) -> bool:
        self.calls.append(("ping", None))
        if self.fail:
            raise RedisError("redis-password=do-not-log")
        return True

    def llen(self, queue_name: str) -> int:
        self.calls.append(("llen", queue_name))
        if self.fail:
            raise RedisError("redis-password=do-not-log")
        return self.depths[queue_name]


@pytest.fixture
def monitoring_env(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[TestClient, sessionmaker[Session], MonitoringRedis]]:
    test_engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=test_engine)
    test_sessions = sessionmaker(
        bind=test_engine,
        autoflush=False,
        autocommit=False,
    )
    redis_mock = MonitoringRedis()

    monkeypatch.setattr(main_module, "engine", test_engine)
    monkeypatch.setattr(scheduler, "SessionLocal", test_sessions)
    monkeypatch.setattr(worker, "SessionLocal", test_sessions)
    monkeypatch.setattr(worker, "engine", test_engine)
    monkeypatch.setattr(scheduler, "enqueue_task", lambda *_: None)
    monkeypatch.setattr(queue, "redis_client", redis_mock)

    def override_get_db():
        db = test_sessions()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(app) as client:
            yield client, test_sessions, redis_mock
    finally:
        app.dependency_overrides.clear()
        test_engine.dispose()


def _insert_execution(
    db: Session,
    task_id: str,
    outcome: str,
    duration_ms: float,
    started_at: datetime,
    retry_attempt: bool = False,
    error_category: str | None = None,
) -> None:
    db.add(
        TaskExecution(
            task_id=task_id,
            worker_id="metrics-worker",
            started_at=started_at,
            finished_at=started_at + timedelta(milliseconds=duration_ms),
            duration_ms=duration_ms,
            outcome=outcome,
            retry_attempt=retry_attempt,
            error_category=error_category,
        )
    )


def test_health_liveness_and_readiness(monitoring_env) -> None:
    client, _, redis_mock = monitoring_env

    health = client.get("/health")
    live = client.get("/health/live")
    ready = client.get("/health/ready")

    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.headers["x-content-type-options"] == "nosniff"
    assert health.headers["x-frame-options"] == "DENY"
    assert live.status_code == 200
    assert live.json() == {"status": "alive"}
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"

    redis_mock.fail = True
    not_ready = client.get("/health/ready")
    assert not_ready.status_code == 503
    assert not_ready.json()["redis_status"] == "unavailable"
    assert client.get("/health/live").status_code == 200


def test_queue_monitoring_reports_depths_without_consuming(
    monitoring_env,
) -> None:
    client, _, redis_mock = monitoring_env

    response = client.get("/monitoring/queues")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "healthy"
    assert body["depths"] == {"high": 3, "medium": 2, "low": 1}
    assert body["total_queued_tasks"] == 6
    assert body["database_status"] == "available"
    assert [operation for operation, _ in redis_mock.calls] == [
        "ping",
        "llen",
        "llen",
        "llen",
    ]


def test_redis_failure_returns_degraded_monitoring_and_hides_credentials(
    monitoring_env,
) -> None:
    client, _, redis_mock = monitoring_env
    client.get("/monitoring/queues")
    redis_mock.fail = True

    queues_response = client.get("/monitoring/queues")
    overview = client.get("/monitoring/overview")

    assert queues_response.status_code == 200
    assert queues_response.json()["status"] == "degraded"
    assert queues_response.json()["redis_status"] == "unavailable"
    assert queues_response.json()["depths"] == {
        "high": None,
        "medium": None,
        "low": None,
    }
    assert queues_response.json()["last_successful_queue_check"] is not None
    assert "do-not-log" not in queues_response.text
    assert overview.status_code == 200
    assert overview.json()["application_status"] == "degraded"
    assert overview.json()["tasks"]["retained_total"] == 0


def test_database_failure_is_degraded_and_readiness_returns_503(
    monitoring_env,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _, _ = monitoring_env
    monkeypatch.setattr(monitoring_service, "check_database", lambda _: False)

    ready = client.get("/health/ready")
    overview = client.get("/monitoring/overview")
    queues = client.get("/monitoring/queues")

    assert ready.status_code == 503
    assert ready.json()["database_status"] == "unavailable"
    assert overview.status_code == 200
    assert overview.json()["application_status"] == "degraded"
    assert overview.json()["tasks"] is None
    assert queues.status_code == 200
    assert queues.json()["database_status"] == "unavailable"
    assert queues.json()["scheduled_pending_tasks"] is None
    for path in (
        "/monitoring/workers",
        "/monitoring/metrics",
        "/monitoring/failures",
    ):
        assert client.get(path).status_code == 503


def test_database_health_check_remains_degraded_if_rollback_also_fails() -> None:
    class UnavailableSession:
        def scalar(self, _: object) -> int:
            raise SQLAlchemyError("database unavailable")

        def rollback(self) -> None:
            raise SQLAlchemyError("rollback unavailable")

    assert monitoring_service.check_database(UnavailableSession()) is False


def test_metrics_use_persisted_task_execution_retry_and_dlq_data(
    monitoring_env,
) -> None:
    client, sessions, _ = monitoring_env
    task_responses = {
        name: client.post(
            "/tasks",
            json={"name": name, "status": task_status},
        ).json()
        for name, task_status in (
            ("pending", "pending"),
            ("retry-pending", "pending"),
            ("in-progress", "in_progress"),
            ("completed", "completed"),
            ("failed", "failed"),
            ("cancelled", "cancelled"),
        )
    }
    future = client.post(
        "/tasks",
        json={
            "name": "scheduled-pending",
            "scheduled_at": "2099-01-01T09:00:00Z",
        },
    ).json()
    timestamp = datetime(2026, 12, 26, 8, 0, tzinfo=timezone.utc)

    with sessions() as db:
        retry_task = db.get(Task, task_responses["retry-pending"]["task_id"])
        assert retry_task is not None
        retry_task.retry_count = 2
        failed_task = db.get(Task, task_responses["failed"]["task_id"])
        completed_task = db.get(Task, task_responses["completed"]["task_id"])
        assert failed_task is not None and completed_task is not None
        _insert_execution(
            db,
            completed_task.task_id,
            "succeeded",
            100.0,
            timestamp,
        )
        _insert_execution(
            db,
            failed_task.task_id,
            "failed",
            300.0,
            timestamp + timedelta(seconds=1),
            retry_attempt=True,
            error_category="ValueError",
        )
        _insert_execution(
            db,
            failed_task.task_id,
            "failed",
            500.0,
            timestamp + timedelta(seconds=2),
            error_category="ValueError",
        )
        db.add(
            DeadLetterTask(
                task_id=failed_task.task_id,
                name=failed_task.name,
                description=failed_task.description,
                priority=failed_task.priority,
                original_created_at=failed_task.created_at,
                max_retries=failed_task.max_retries,
                retry_count=failed_task.retry_count,
                last_error="final failure",
                first_failed_at=timestamp,
                failed_at=timestamp + timedelta(seconds=2),
                failure_count=2,
                redrive_count=3,
            )
        )
        db.add(
            DeadLetterTask(
                task_id=completed_task.task_id,
                name=completed_task.name,
                description=completed_task.description,
                priority=completed_task.priority,
                original_created_at=completed_task.created_at,
                max_retries=completed_task.max_retries,
                retry_count=4,
                last_error="resolved error",
                first_failed_at=timestamp,
                failed_at=timestamp,
                failure_count=1,
                redrive_count=1,
                resolved_at=timestamp + timedelta(seconds=3),
            )
        )
        db.commit()

    metrics = client.get("/monitoring/metrics")
    queues = client.get("/monitoring/queues")
    failures = client.get("/monitoring/failures")

    assert metrics.status_code == 200
    body = metrics.json()
    assert body["tasks"] == {
        "total_created": 7,
        "retained_total": 7,
        "pending": 3,
        "in_progress": 1,
        "completed": 1,
        "failed": 1,
        "cancelled": 1,
    }
    assert body["executions"]["total_successful_executions"] == 1
    assert body["executions"]["total_failed_executions"] == 2
    assert body["executions"]["average_execution_duration_ms"] == 300
    assert body["executions"]["maximum_execution_duration_ms"] == 500
    assert body["executions"]["task_success_rate"] == 0.5
    assert body["executions"]["task_failure_rate"] == 0.5
    assert body["retries"]["total_retry_attempts"] == 1
    assert body["retries"]["tasks_awaiting_retries"] == 1
    assert body["retries"]["retry_exhaustion_count"] == 3
    assert body["retries"]["active_dlq_records"] == 1
    assert body["retries"]["resolved_dlq_records"] == 1
    assert body["retries"]["manual_dlq_redrive_count"] == 4
    assert body["retries"]["common_failure_categories"] == [
        {"category": "ValueError", "count": 2}
    ]
    assert queues.json()["scheduled_pending_tasks"] == 1
    assert failures.status_code == 200
    assert len(failures.json()["recent_failures"]) == 2
    assert failures.json()["recent_failures"][0]["error_category"] == "ValueError"
    assert future["status"] == "pending"


def test_worker_monitoring_computes_offline_status_and_counts(
    monitoring_env,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, sessions, _ = monitoring_env
    monkeypatch.setenv(WORKER_OFFLINE_TIMEOUT_ENV, "5")
    worker_ids = ("monitor-worker-a", "monitor-worker-b")
    for worker_id in worker_ids:
        monkeypatch.setattr(worker, "WORKER_ID", worker_id)
        worker._register_worker()

    with sessions() as db:
        first = db.get(WorkerRecord, worker_ids[0])
        assert first is not None
        first.status = "active"
        first.current_task_id = "current-task"
        first.last_heartbeat_at = (
            datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(seconds=60)
        )
        first.total_processed_task_count = 4
        db.commit()

    response = client.get("/monitoring/workers")

    assert response.status_code == 200
    body = response.json()
    assert body["counts"] == {"total": 2, "active": 0, "idle": 1, "offline": 1}
    assert body["workers"][0]["worker_id"] == worker_ids[1]
    stale_worker = next(
        item for item in body["workers"] if item["worker_id"] == worker_ids[0]
    )
    assert stale_worker["status"] == "offline"
    assert stale_worker["current_task_id"] == "current-task"
    assert stale_worker["total_processed_task_count"] == 4


def test_log_configuration_and_json_formatter_are_structured_and_redacted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root_logger = logging.getLogger()
    monkeypatch.setattr(root_logger, "handlers", [])
    monkeypatch.setattr(root_logger, "level", logging.WARNING)
    monkeypatch.setenv(LOG_LEVEL_ENV, "DEBUG")

    configure_logging()
    assert configured_log_level() == logging.DEBUG
    assert root_logger.level == logging.DEBUG

    try:
        raise ValueError("secret-token=should-not-be-logged")
    except ValueError:
        record = logging.LogRecord(
            "app.worker",
            logging.ERROR,
            __file__,
            1,
            "worker failed",
            (),
            sys.exc_info(),
        )
    record.event = "task.failed"
    record.task_id = "task-1"
    formatted = JsonLogFormatter().format(record)
    parsed = json.loads(formatted)

    assert parsed["level"] == "ERROR"
    assert parsed["event"] == "task.failed"
    assert parsed["task_id"] == "task-1"
    assert parsed["exception_type"] == "ValueError"
    assert "traceback" in parsed
    assert "should-not-be-logged" not in formatted


def test_monitoring_configuration_values_validate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(WORKER_HEARTBEAT_INTERVAL_ENV, "2.5")
    monkeypatch.setenv(WORKER_OFFLINE_TIMEOUT_ENV, "9")

    assert worker_heartbeat_interval() == 2.5
    assert worker_offline_timeout() == 9.0

    monkeypatch.setenv(WORKER_HEARTBEAT_INTERVAL_ENV, "0")
    with pytest.raises(ValueError, match=WORKER_HEARTBEAT_INTERVAL_ENV):
        worker_heartbeat_interval()

    monkeypatch.setenv(LOG_LEVEL_ENV, "NOT_A_LEVEL")
    with pytest.raises(ValueError, match=LOG_LEVEL_ENV):
        configured_log_level()
