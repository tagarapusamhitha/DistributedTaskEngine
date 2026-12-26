
import logging
import os
import platform
import signal
import socket
import threading
import time
import math
from datetime import datetime, timedelta
from uuid import uuid4

from redis.exceptions import RedisError
from sqlalchemy import case, exists, func, literal_column, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.config import settings, worker_heartbeat_interval
from app.database import SessionLocal, engine, insert_for_dialect
from app.logging_config import configure_logging
from app.models import DeadLetterTask, Task, TaskExecution, WorkerRecord
from app.queue import close_redis_client, dequeue_task
from app.scheduler import enqueue_due_task, utc_now_naive


WORKER_ID = settings.worker_id or (
    f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"
)
WORKER_VERSION = settings.worker_version or platform.python_version()
STALE_TASK_TIMEOUT_SECONDS = settings.worker_stale_task_timeout_seconds
logger = logging.getLogger(__name__)
_worker_state_lock = threading.Lock()
_worker_status = "idle"
_current_task_id: str | None = None


def _execute_task(task: Task) -> None:
    if task.name == "FAIL_TEST":
        raise ValueError("Simulated task processing failure")

    time.sleep(settings.task_processing_delay_seconds)


def _set_local_worker_state(status: str, task_id: str | None) -> None:
    global _worker_status, _current_task_id
    with _worker_state_lock:
        _worker_status = status
        _current_task_id = task_id


def _local_worker_state() -> tuple[str, str | None]:
    with _worker_state_lock:
        return _worker_status, _current_task_id


def _register_worker() -> None:
    now = utc_now_naive()
    with SessionLocal() as db:
        statement = insert_for_dialect(db, WorkerRecord).values(
            worker_id=WORKER_ID,
            host_name=socket.gethostname(),
            process_id=os.getpid(),
            worker_version=WORKER_VERSION,
            status="idle",
            started_at=now,
            last_heartbeat_at=now,
            current_task_id=None,
            completed_task_count=0,
            failed_task_count=0,
            total_processed_task_count=0,
        )
        db.execute(
            statement.on_conflict_do_update(
                index_elements=[WorkerRecord.worker_id],
                set_={
                    "host_name": statement.excluded.host_name,
                    "process_id": statement.excluded.process_id,
                    "worker_version": statement.excluded.worker_version,
                    "status": "idle",
                    "started_at": now,
                    "last_heartbeat_at": now,
                    "current_task_id": None,
                },
            )
        )
        db.commit()
    _set_local_worker_state("idle", None)
    logger.info(
        "Worker registered.",
        extra={
            "event": "worker.registered",
            "worker_id": WORKER_ID,
            "host_name": socket.gethostname(),
            "process_id": os.getpid(),
        },
    )


def _update_worker_record(
    db: Session,
    status: str,
    task_id: str | None,
    *,
    processed_delta: int = 0,
    completed_delta: int = 0,
    failed_delta: int = 0,
) -> None:
    db.execute(
        update(WorkerRecord)
        .where(WorkerRecord.worker_id == WORKER_ID)
        .values(
            status=status,
            current_task_id=task_id,
            last_heartbeat_at=func.current_timestamp(),
            total_processed_task_count=(
                WorkerRecord.total_processed_task_count + processed_delta
            ),
            completed_task_count=(
                WorkerRecord.completed_task_count + completed_delta
            ),
            failed_task_count=WorkerRecord.failed_task_count + failed_delta,
        )
    )


def _heartbeat_once() -> None:
    status, task_id = _local_worker_state()
    with SessionLocal() as db:
        result = db.execute(
            update(WorkerRecord)
            .where(WorkerRecord.worker_id == WORKER_ID)
            .values(
                status=status,
                current_task_id=task_id,
                last_heartbeat_at=func.current_timestamp(),
            )
        )
        if result.rowcount != 1:
            db.rollback()
            _register_worker()
            return
        if status == "active" and task_id is not None:
            db.execute(
                update(Task)
                .where(
                    Task.task_id == task_id,
                    Task.status == "in_progress",
                )
                .values(updated_at=func.current_timestamp())
            )
        db.commit()


def _heartbeat_loop(
    stop_event: threading.Event,
    interval_seconds: float,
) -> None:
    outage_logged = False
    while not stop_event.wait(interval_seconds):
        try:
            _heartbeat_once()
        except SQLAlchemyError:
            if not outage_logged:
                logger.exception(
                    "Worker heartbeat update failed.",
                    extra={
                        "event": "worker.heartbeat_failed",
                        "worker_id": WORKER_ID,
                    },
                )
                outage_logged = True
        else:
            if outage_logged:
                logger.info(
                    "Worker heartbeat updates resumed.",
                    extra={
                        "event": "worker.heartbeat_resumed",
                        "worker_id": WORKER_ID,
                    },
                )
                outage_logged = False


def _mark_worker_stopped() -> None:
    _set_local_worker_state("idle", None)
    with SessionLocal() as db:
        db.execute(
            update(WorkerRecord)
            .where(WorkerRecord.worker_id == WORKER_ID)
            .values(
                status="offline",
                current_task_id=None,
                last_heartbeat_at=func.current_timestamp(),
            )
        )
        db.commit()
    logger.info(
        "Worker stopped.",
        extra={"event": "worker.stopped", "worker_id": WORKER_ID},
    )


def _clear_worker_task(task_id: str) -> None:
    _set_local_worker_state("idle", None)
    try:
        with SessionLocal() as db:
            db.execute(
                update(WorkerRecord)
                .where(
                    WorkerRecord.worker_id == WORKER_ID,
                    WorkerRecord.current_task_id == task_id,
                )
                .values(
                    status="idle",
                    current_task_id=None,
                    last_heartbeat_at=func.current_timestamp(),
                )
            )
            db.commit()
    except SQLAlchemyError:
        logger.exception(
            "Could not clear the worker's current task.",
            extra={
                "event": "worker.state_update_failed",
                "worker_id": WORKER_ID,
                "task_id": task_id,
            },
        )


def _finish_execution(
    db: Session,
    execution_id: int,
    outcome: str,
    duration_ms: float,
    error_category: str | None = None,
) -> None:
    db.execute(
        update(TaskExecution)
        .where(
            TaskExecution.execution_id == execution_id,
            TaskExecution.outcome == "running",
        )
        .values(
            outcome=outcome,
            finished_at=utc_now_naive(),
            duration_ms=max(duration_ms, 0.0),
            error_category=error_category,
        )
    )


def _insertion_order(db: Session):
    if db.get_bind().dialect.name == "sqlite":
        return literal_column("rowid")
    return Task.task_id


def _record_dead_letter(
    db: Session,
    task: Task,
    retry_count: int,
    last_error: str,
    failed_at: datetime,
) -> None:
    failed_at = utc_now_naive(failed_at)
    statement = insert_for_dialect(db, DeadLetterTask).values(
        task_id=task.task_id,
        name=task.name,
        description=task.description,
        priority=task.priority,
        scheduled_at=task.scheduled_at,
        original_created_at=task.created_at,
        max_retries=task.max_retries,
        retry_count=retry_count,
        last_error=last_error,
        first_failed_at=failed_at,
        failed_at=failed_at,
        failure_count=1,
        resolved_at=None,
    )
    db.execute(
        statement.on_conflict_do_update(
            index_elements=[DeadLetterTask.task_id],
            set_={
                "max_retries": statement.excluded.max_retries,
                "retry_count": statement.excluded.retry_count,
                "last_error": statement.excluded.last_error,
                "failed_at": statement.excluded.failed_at,
                "failure_count": DeadLetterTask.failure_count + 1,
                "resolved_at": None,
            },
        )
    )


def _enqueue_task_safely(task_id: str, reason: str) -> None:
    try:
        enqueue_due_task(task_id)
    except (RedisError, ValueError):
        logger.exception(
            "Could not queue pending task; the database will recover it.",
            extra={
                "event": "worker.retry_queue_failed",
                "worker_id": WORKER_ID,
                "task_id": task_id,
                "queue": reason,
            },
        )


def _recover_stale_tasks(now: datetime | None = None) -> None:
    db = SessionLocal()
    current_time = utc_now_naive(now)
    stale_before = current_time - timedelta(
        seconds=STALE_TASK_TIMEOUT_SECONDS
    )
    recovered_tasks: list[str] = []

    try:
        stale_tasks = db.scalars(
            select(Task).where(
                Task.status == "in_progress",
                Task.updated_at < stale_before,
            ).order_by(Task.updated_at, _insertion_order(db))
        ).all()

        for task in stale_tasks:
            next_retry_count = task.retry_count + 1
            result = db.execute(
                update(Task)
                .where(
                    Task.task_id == task.task_id,
                    Task.status == "in_progress",
                    Task.retry_count == task.retry_count,
                    Task.updated_at < stale_before,
                )
                .values(
                    retry_count=next_retry_count,
                    last_error="Worker lease expired before task completion",
                    enqueued_at=None,
                    status=case(
                        (next_retry_count <= Task.max_retries, "pending"),
                        else_="failed",
                    ),
                    updated_at=func.current_timestamp(),
                )
            )
            if result.rowcount == 1:
                running_executions = db.scalars(
                    select(TaskExecution).where(
                        TaskExecution.task_id == task.task_id,
                        TaskExecution.outcome == "running",
                    )
                ).all()
                for execution in running_executions:
                    started_at = utc_now_naive(execution.started_at)
                    duration_ms = (
                        current_time - started_at
                    ).total_seconds() * 1000
                    _finish_execution(
                        db,
                        execution.execution_id,
                        "interrupted",
                        duration_ms,
                        "WorkerLeaseExpired",
                    )

                if next_retry_count <= task.max_retries:
                    recovered_tasks.append(task.task_id)
                else:
                    _record_dead_letter(
                        db,
                        task,
                        next_retry_count,
                        "Worker lease expired before task completion",
                        current_time,
                    )
                    logger.error(
                        "Stale task exhausted its retries.",
                        extra={
                            "event": "task.retry_exhausted",
                            "worker_id": WORKER_ID,
                            "task_id": task.task_id,
                            "retry_count": next_retry_count,
                            "max_retries": task.max_retries,
                            "error_type": "WorkerLeaseExpired",
                        },
                    )

        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

    for task_id in recovered_tasks:
        logger.warning(
            "Stale task was returned to the retry queue.",
            extra={
                "event": "task.stale_recovered",
                "worker_id": WORKER_ID,
                "task_id": task_id,
            },
        )
        _enqueue_task_safely(task_id, "recovered")


def _next_pending_task_id(now: datetime | None = None) -> str | None:
    db = SessionLocal()
    current_time = utc_now_naive(now)
    try:
        priority_order = case(
            (Task.priority == "high", 0),
            (Task.priority == "medium", 1),
            (Task.priority == "low", 2),
            else_=3,
        )
        return db.scalar(
            select(Task.task_id)
            .where(
                Task.status == "pending",
                or_(
                    Task.scheduled_at.is_(None),
                    Task.scheduled_at <= current_time,
                ),
            )
            .order_by(
                priority_order,
                func.coalesce(
                    Task.enqueued_at,
                    Task.scheduled_at,
                    Task.created_at,
                ),
                _insertion_order(db),
            )
            .limit(1)
        )
    finally:
        db.close()


def process_task(
    task_id: str,
    now: datetime | None = None,
    stop_event: threading.Event | None = None,
) -> None:
    if stop_event is not None and stop_event.is_set():
        return
    db = SessionLocal()
    current_time = utc_now_naive(now)
    claimed = False
    execution_id: int | None = None

    try:
        claim = db.execute(
            update(Task)
            .where(
                Task.task_id == task_id,
                Task.status == "pending",
                or_(
                    Task.scheduled_at.is_(None),
                    Task.scheduled_at <= current_time,
                ),
            )
            .values(
                status="in_progress",
                enqueued_at=None,
                updated_at=func.current_timestamp(),
            )
        )

        if claim.rowcount != 1:
            db.commit()
            logger.info(
                "Task was missing, not due, or already claimed; skipping.",
                extra={
                    "event": "task.claim_skipped",
                    "worker_id": WORKER_ID,
                    "task_id": task_id,
                },
            )
            return

        task = db.get(Task, task_id)
        if task is None:
            db.rollback()
            logger.warning(
                "Claimed task disappeared before execution.",
                extra={
                    "event": "task.claim_lost",
                    "worker_id": WORKER_ID,
                    "task_id": task_id,
                },
            )
            return

        claimed_retry_count = task.retry_count
        prior_execution = db.scalar(
            select(exists().where(TaskExecution.task_id == task_id))
        )
        attempt = TaskExecution(
            task_id=task_id,
            worker_id=WORKER_ID,
            started_at=utc_now_naive(),
            outcome="running",
            retry_attempt=claimed_retry_count > 0 or bool(prior_execution),
        )
        db.add(attempt)
        db.flush()
        execution_id = attempt.execution_id
        _update_worker_record(db, "active", task_id, processed_delta=1)
        _set_local_worker_state("active", task_id)
        claimed = True
        db.commit()
        if execution_id is None:
            raise RuntimeError("Task execution record did not receive an ID")
        attempt_started = time.monotonic()

        logger.info(
            "Task execution started.",
            extra={
                "event": "task.execution_started",
                "worker_id": WORKER_ID,
                "task_id": task_id,
                "priority": task.priority,
                "retry_count": claimed_retry_count,
            },
        )

        try:
            _execute_task(task)
        except Exception as exc:
            duration_ms = (time.monotonic() - attempt_started) * 1000
            db.rollback()
            task = db.get(Task, task_id)
            if task is None:
                _finish_execution(
                    db,
                    execution_id,
                    "failed",
                    duration_ms,
                    type(exc).__name__,
                )
                _update_worker_record(
                    db,
                    "idle",
                    None,
                    failed_delta=1,
                )
                db.commit()
                logger.error(
                    "Task was deleted after its execution failed.",
                    extra={
                        "event": "task.execution_failed_after_delete",
                        "worker_id": WORKER_ID,
                        "task_id": task_id,
                        "error_type": type(exc).__name__,
                    },
                )
                return

            next_retry_count = claimed_retry_count + 1
            retrying = next_retry_count <= task.max_retries

            if retrying:
                delay = 2**next_retry_count
                if stop_event is not None:
                    stop_event.wait(delay)
                else:
                    time.sleep(delay)

            result = db.execute(
                update(Task)
                .where(
                    Task.task_id == task_id,
                    Task.status == "in_progress",
                    Task.retry_count == claimed_retry_count,
                )
                .values(
                    retry_count=next_retry_count,
                    last_error=str(exc),
                    enqueued_at=None,
                    status="pending" if retrying else "failed",
                    updated_at=func.current_timestamp(),
                )
            )

            if result.rowcount != 1:
                db.rollback()
                _finish_execution(
                    db,
                    execution_id,
                    "interrupted",
                    duration_ms,
                    "TaskClaimExpired",
                )
                db.commit()
                logger.warning(
                    "Task claim expired before its failure could be saved.",
                    extra={
                        "event": "task.failure_claim_expired",
                        "worker_id": WORKER_ID,
                        "task_id": task_id,
                    },
                )
                return

            _finish_execution(
                db,
                execution_id,
                "failed",
                duration_ms,
                type(exc).__name__,
            )
            _update_worker_record(
                db,
                "idle",
                None,
                failed_delta=1,
            )

            if not retrying:
                _record_dead_letter(
                    db,
                    task,
                    next_retry_count,
                    str(exc),
                    utc_now_naive(),
                )

            db.commit()
            _set_local_worker_state("idle", None)
            if retrying:
                logger.warning(
                    "Task failed and will be retried.",
                    extra={
                        "event": "task.retry_scheduled",
                        "worker_id": WORKER_ID,
                        "task_id": task_id,
                        "retry_count": next_retry_count,
                        "max_retries": task.max_retries,
                        "delay_seconds": 2**next_retry_count,
                        "error_type": type(exc).__name__,
                    },
                )
                if stop_event is None or not stop_event.is_set():
                    _enqueue_task_safely(task_id, "retry")
            else:
                logger.error(
                    "Task exhausted all retries and entered the DLQ.",
                    extra={
                        "event": "task.retry_exhausted",
                        "worker_id": WORKER_ID,
                        "task_id": task_id,
                        "retry_count": next_retry_count,
                        "max_retries": task.max_retries,
                        "error_type": type(exc).__name__,
                    },
                )
            return

        duration_ms = (time.monotonic() - attempt_started) * 1000
        result = db.execute(
            update(Task)
            .where(
                Task.task_id == task_id,
                Task.status == "in_progress",
                Task.retry_count == claimed_retry_count,
            )
            .values(
                status="completed",
                updated_at=func.current_timestamp(),
            )
        )

        if result.rowcount != 1:
            db.rollback()
            _finish_execution(
                db,
                execution_id,
                "interrupted",
                duration_ms,
                "TaskClaimExpired",
            )
            db.commit()
            logger.warning(
                "Task claim expired before completion could be saved.",
                extra={
                    "event": "task.completion_claim_expired",
                    "worker_id": WORKER_ID,
                    "task_id": task_id,
                },
            )
            return

        _finish_execution(
            db,
            execution_id,
            "succeeded",
            duration_ms,
        )
        _update_worker_record(
            db,
            "idle",
            None,
            completed_delta=1,
        )
        db.commit()
        _set_local_worker_state("idle", None)
        logger.info(
            "Task execution completed successfully.",
            extra={
                "event": "task.execution_succeeded",
                "worker_id": WORKER_ID,
                "task_id": task_id,
                "duration_ms": round(duration_ms, 3),
            },
        )
    finally:
        db.close()
        if claimed:
            _clear_worker_task(task_id)


def _release_queue_reservation(task_id: str) -> None:
    with SessionLocal() as db:
        db.execute(
            update(Task)
            .where(
                Task.task_id == task_id,
                Task.status == "pending",
            )
            .values(enqueued_at=None)
        )
        db.commit()


def start_worker(stop_event: threading.Event | None = None) -> None:
    configure_logging()
    requested_stop = stop_event or threading.Event()
    heartbeat_interval = worker_heartbeat_interval()
    _register_worker()

    worker_stop_event = threading.Event()
    heartbeat_thread = threading.Thread(
        target=_heartbeat_loop,
        args=(worker_stop_event, heartbeat_interval),
        name=f"heartbeat-{WORKER_ID}",
        daemon=True,
    )
    logger.info(
        "Worker started.",
        extra={
            "event": "worker.started",
            "worker_id": WORKER_ID,
            "process_id": os.getpid(),
            "host_name": socket.gethostname(),
        },
    )
    heartbeat_thread.start()

    try:
        while not requested_stop.is_set():
            try:
                timeout = max(1, math.ceil(settings.worker_poll_interval_seconds))
                result = dequeue_task(timeout=timeout)
            except RedisError:
                logger.exception(
                    "Redis is unavailable; worker will check database state.",
                    extra={
                        "event": "worker.redis_unavailable",
                        "worker_id": WORKER_ID,
                    },
                )
                result = None

            if requested_stop.is_set():
                if result is not None:
                    _release_queue_reservation(result[1])
                break

            try:
                _recover_stale_tasks()
                if requested_stop.is_set():
                    if result is not None:
                        _release_queue_reservation(result[1])
                    break
                task_id = _next_pending_task_id()
                if task_id is not None and not requested_stop.is_set():
                    process_task(task_id, stop_event=requested_stop)
            except Exception:
                logger.exception(
                    "Worker encountered an unexpected processing error.",
                    extra={
                        "event": "worker.processing_error",
                        "worker_id": WORKER_ID,
                    },
                )

            if result is None and not requested_stop.is_set():
                requested_stop.wait(settings.worker_poll_interval_seconds)
    except KeyboardInterrupt:
        requested_stop.set()
        logger.info(
            "Worker shutdown requested.",
            extra={"event": "worker.shutdown_requested", "worker_id": WORKER_ID},
        )
    finally:
        worker_stop_event.set()
        heartbeat_thread.join(timeout=settings.worker_shutdown_grace_seconds)
        if heartbeat_thread.is_alive():
            logger.error(
                "Heartbeat thread did not stop before the shutdown deadline.",
                extra={
                    "event": "worker.heartbeat_shutdown_timeout",
                    "worker_id": WORKER_ID,
                },
            )
        else:
            try:
                _mark_worker_stopped()
            except SQLAlchemyError:
                logger.exception(
                    "Could not mark worker offline during shutdown.",
                    extra={
                        "event": "worker.shutdown_update_failed",
                        "worker_id": WORKER_ID,
                    },
                )
        close_redis_client()


def main() -> None:
    stop_event = threading.Event()
    original_handlers = {}

    def request_shutdown(signum, _frame) -> None:
        logger.info(
            "Worker shutdown requested.",
            extra={
                "event": "worker.shutdown_requested",
                "worker_id": WORKER_ID,
                "signal": signum,
            },
        )
        stop_event.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        original_handlers[signum] = signal.signal(signum, request_shutdown)
    try:
        start_worker(stop_event)
    finally:
        for signum, handler in original_handlers.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    main()
