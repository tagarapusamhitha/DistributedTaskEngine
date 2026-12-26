import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Any

from redis.exceptions import RedisError
from sqlalchemy import case, func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app import queue
from app.config import worker_offline_timeout
from app.models import (
    DeadLetterTask,
    Task,
    TaskCreationEvent,
    TaskExecution,
    WorkerRecord,
)


logger = logging.getLogger(__name__)
_queue_check_lock = threading.Lock()
_last_successful_queue_check: datetime | None = None
WORKER_LIST_LIMIT = 500
RECENT_FAILURE_LIMIT = 50
FAILURE_CATEGORY_LIMIT = 5


def _utc_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def rollback_database_session(db: Session) -> None:
    try:
        db.rollback()
    except SQLAlchemyError as exc:
        logger.exception(
            "Could not roll back a failed monitoring database session.",
            exc_info=exc,
            extra={"event": "monitoring.database_rollback_failed"},
        )


def check_database(db: Session) -> bool:
    try:
        return db.scalar(text("SELECT 1")) == 1
    except SQLAlchemyError as exc:
        logger.exception(
            "Database health check failed.",
            exc_info=exc,
            extra={"event": "monitoring.database_unavailable"},
        )
        rollback_database_session(db)
        return False


def check_redis() -> bool:
    try:
        return bool(queue.redis_client.ping())
    except RedisError as exc:
        logger.warning(
            "Redis health check failed.",
            exc_info=exc,
            extra={
                "event": "monitoring.redis_unavailable",
                "error_type": type(exc).__name__,
            },
        )
        return False


def inspect_redis_queues() -> dict[str, Any]:
    global _last_successful_queue_check
    checked_at = datetime.now(timezone.utc)
    queue_names = {
        "high": queue.HIGH_PRIORITY_QUEUE,
        "medium": queue.MEDIUM_PRIORITY_QUEUE,
        "low": queue.LOW_PRIORITY_QUEUE,
    }

    try:
        if not queue.redis_client.ping():
            raise RedisError("Redis PING returned false")
        depths = {
            priority: int(queue.redis_client.llen(queue_name))
            for priority, queue_name in queue_names.items()
        }
    except RedisError as exc:
        logger.warning(
            "Redis queue inspection failed.",
            exc_info=exc,
            extra={
                "event": "monitoring.queue_inspection_failed",
                "error_type": type(exc).__name__,
            },
        )
        with _queue_check_lock:
            last_successful = _last_successful_queue_check
        return {
            "status": "degraded",
            "redis_status": "unavailable",
            "depths": {"high": None, "medium": None, "low": None},
            "total_queued_tasks": None,
            "checked_at": checked_at,
            "last_successful_queue_check": last_successful,
            "inspection_error": type(exc).__name__,
        }

    with _queue_check_lock:
        _last_successful_queue_check = checked_at
    return {
        "status": "healthy",
        "redis_status": "available",
        "depths": depths,
        "total_queued_tasks": sum(depths.values()),
        "checked_at": checked_at,
        "last_successful_queue_check": checked_at,
        "inspection_error": None,
    }


def load_task_counts(db: Session) -> dict[str, int]:
    status_counts = {
        status: count
        for status, count in db.execute(
            select(Task.status, func.count()).group_by(Task.status)
        )
    }
    retained_total = sum(status_counts.values())
    total_created = db.scalar(
        select(func.count()).select_from(TaskCreationEvent)
    )
    return {
        "total_created": int(total_created or 0),
        "retained_total": retained_total,
        "pending": status_counts.get("pending", 0),
        "in_progress": status_counts.get("in_progress", 0),
        "completed": status_counts.get("completed", 0),
        "failed": status_counts.get("failed", 0),
        "cancelled": status_counts.get("cancelled", 0),
    }


def load_execution_metrics(
    db: Session,
    task_counts: dict[str, int] | None = None,
) -> dict[str, int | float | None]:
    aggregate = db.execute(
        select(
            func.sum(case((TaskExecution.outcome == "succeeded", 1), else_=0)),
            func.sum(case((TaskExecution.outcome == "failed", 1), else_=0)),
            func.sum(
                case((TaskExecution.retry_attempt.is_(True), 1), else_=0)
            ),
            func.avg(
                case(
                    (
                        TaskExecution.outcome.in_(("succeeded", "failed")),
                        TaskExecution.duration_ms,
                    ),
                    else_=None,
                )
            ),
            func.max(
                case(
                    (
                        TaskExecution.outcome.in_(("succeeded", "failed")),
                        TaskExecution.duration_ms,
                    ),
                    else_=None,
                )
            ),
        )
    ).one()
    successful = int(aggregate[0] or 0)
    failed = int(aggregate[1] or 0)
    terminal_tasks = task_counts or load_task_counts(db)
    terminal_count = terminal_tasks["completed"] + terminal_tasks["failed"]
    return {
        "total_successful_executions": successful,
        "total_failed_executions": failed,
        "total_retry_attempts": int(aggregate[2] or 0),
        "average_execution_duration_ms": (
            float(aggregate[3]) if aggregate[3] is not None else None
        ),
        "maximum_execution_duration_ms": (
            float(aggregate[4]) if aggregate[4] is not None else None
        ),
        "task_success_rate": (
            terminal_tasks["completed"] / terminal_count
            if terminal_count
            else 0.0
        ),
        "task_failure_rate": (
            terminal_tasks["failed"] / terminal_count if terminal_count else 0.0
        ),
    }


def load_retry_metrics(db: Session) -> dict[str, Any]:
    pending_retries = db.scalar(
        select(func.count()).select_from(Task).where(
            Task.status == "pending",
            Task.retry_count > 0,
        )
    )
    retry_attempts = db.scalar(
        select(
            func.sum(
                case((TaskExecution.retry_attempt.is_(True), 1), else_=0)
            )
        )
    )
    dlq_aggregate = db.execute(
        select(
            func.sum(case((DeadLetterTask.resolved_at.is_(None), 1), else_=0)),
            func.sum(case((DeadLetterTask.resolved_at.is_not(None), 1), else_=0)),
            func.sum(DeadLetterTask.failure_count),
            func.sum(DeadLetterTask.redrive_count),
            func.max(DeadLetterTask.failed_at),
        )
    ).one()
    recent_execution_failure = db.scalar(
        select(func.max(TaskExecution.finished_at)).where(
            TaskExecution.outcome.in_(("failed", "interrupted"))
        )
    )
    latest_failure_candidates = [
        value
        for value in (dlq_aggregate[4], recent_execution_failure)
        if value is not None
    ]
    most_recent_failure = (
        max(latest_failure_candidates) if latest_failure_candidates else None
    )
    categories = db.execute(
        select(TaskExecution.error_category, func.count())
        .where(
            TaskExecution.error_category.is_not(None),
            TaskExecution.outcome.in_(("failed", "interrupted")),
        )
        .group_by(TaskExecution.error_category)
        .order_by(func.count().desc(), TaskExecution.error_category)
        .limit(FAILURE_CATEGORY_LIMIT)
    ).all()
    return {
        "total_retry_attempts": int(retry_attempts or 0),
        "tasks_awaiting_retries": int(pending_retries or 0),
        "retry_exhaustion_count": int(dlq_aggregate[2] or 0),
        "active_dlq_records": int(dlq_aggregate[0] or 0),
        "resolved_dlq_records": int(dlq_aggregate[1] or 0),
        "manual_dlq_redrive_count": int(dlq_aggregate[3] or 0),
        "most_recent_failure_at": _utc_datetime(most_recent_failure),
        "common_failure_categories": [
            {"category": category, "count": count}
            for category, count in categories
            if category is not None
        ],
    }


def load_metrics(db: Session) -> dict[str, Any]:
    task_counts = load_task_counts(db)
    execution_metrics = load_execution_metrics(db, task_counts)
    retry_metrics = load_retry_metrics(db)
    execution_metrics.pop("total_retry_attempts")
    return {
        "generated_at": datetime.now(timezone.utc),
        "tasks": task_counts,
        "executions": execution_metrics,
        "retries": retry_metrics,
    }


def load_worker_counts(
    db: Session,
    now: datetime | None = None,
) -> dict[str, int]:
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is not None and current_time.utcoffset() is not None:
        current_time = current_time.astimezone(timezone.utc).replace(tzinfo=None)
    cutoff = current_time - timedelta(seconds=worker_offline_timeout())
    total = int(db.scalar(select(func.count()).select_from(WorkerRecord)) or 0)
    active = int(
        db.scalar(
            select(func.count()).select_from(WorkerRecord).where(
                WorkerRecord.status == "active",
                WorkerRecord.last_heartbeat_at >= cutoff,
            )
        )
        or 0
    )
    idle = int(
        db.scalar(
            select(func.count()).select_from(WorkerRecord).where(
                WorkerRecord.status == "idle",
                WorkerRecord.last_heartbeat_at >= cutoff,
            )
        )
        or 0
    )
    return {
        "total": total,
        "active": active,
        "idle": idle,
        "offline": max(total - active - idle, 0),
    }


def load_workers(db: Session, now: datetime | None = None) -> dict[str, Any]:
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None or current_time.utcoffset() is None:
        current_time = current_time.replace(tzinfo=timezone.utc)
    offline_timeout = worker_offline_timeout()
    cutoff = current_time - timedelta(seconds=offline_timeout)
    total = int(db.scalar(select(func.count()).select_from(WorkerRecord)) or 0)
    records = db.scalars(
        select(WorkerRecord)
        .order_by(WorkerRecord.last_heartbeat_at.desc(), WorkerRecord.worker_id)
        .limit(WORKER_LIST_LIMIT)
    ).all()

    workers = []
    for record in records:
        last_heartbeat = _utc_datetime(record.last_heartbeat_at)
        started_at = _utc_datetime(record.started_at)
        if last_heartbeat is None or started_at is None:
            raise RuntimeError("Worker record is missing a required timestamp")
        if last_heartbeat < cutoff:
            status = "offline"
        elif record.status == "offline":
            status = "offline"
        else:
            status = record.status
        heartbeat_age = max((current_time - last_heartbeat).total_seconds(), 0.0)
        workers.append(
            {
                "worker_id": record.worker_id,
                "host_name": record.host_name,
                "process_id": record.process_id,
                "worker_version": record.worker_version,
                "status": status,
                "started_at": started_at,
                "last_heartbeat_at": last_heartbeat,
                "heartbeat_age_seconds": heartbeat_age,
                "current_task_id": record.current_task_id,
                "completed_task_count": record.completed_task_count,
                "failed_task_count": record.failed_task_count,
                "total_processed_task_count": record.total_processed_task_count,
            }
        )

    return {
        "generated_at": datetime.now(timezone.utc),
        "offline_timeout_seconds": offline_timeout,
        "counts": load_worker_counts(db, current_time),
        "workers": workers,
        "truncated": total > WORKER_LIST_LIMIT,
    }


def load_scheduled_pending_count(db: Session, now: datetime | None = None) -> int:
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is not None and current_time.utcoffset() is not None:
        current_time = current_time.astimezone(timezone.utc).replace(tzinfo=None)
    return int(
        db.scalar(
            select(func.count()).select_from(Task).where(
                Task.status == "pending",
                Task.scheduled_at.is_not(None),
                Task.scheduled_at > current_time,
            )
        )
        or 0
    )


def load_recent_failures(db: Session) -> dict[str, Any]:
    rows = db.execute(
        select(
            TaskExecution.task_id,
            TaskExecution.worker_id,
            TaskExecution.outcome,
            TaskExecution.finished_at,
            TaskExecution.duration_ms,
            TaskExecution.retry_attempt,
            TaskExecution.error_category,
            Task.status,
            Task.priority,
            Task.retry_count,
            Task.max_retries,
        )
        .outerjoin(Task, Task.task_id == TaskExecution.task_id)
        .where(TaskExecution.outcome.in_(("failed", "interrupted")))
        .order_by(TaskExecution.finished_at.desc(), TaskExecution.execution_id.desc())
        .limit(RECENT_FAILURE_LIMIT)
    ).all()
    return {
        "generated_at": datetime.now(timezone.utc),
        "retries": load_retry_metrics(db),
        "recent_failures": [
            {
                "task_id": row[0],
                "worker_id": row[1],
                "outcome": row[2],
                "execution_at": _utc_datetime(row[3]),
                "duration_ms": row[4],
                "retry_attempt": row[5],
                "error_category": row[6],
                "current_task_status": row[7],
                "priority": row[8],
                "retry_count": row[9],
                "max_retries": row[10],
            }
            for row in rows
        ],
        "truncated": len(rows) == RECENT_FAILURE_LIMIT,
    }
