
import logging
import os
import time
from datetime import datetime, timedelta

from redis.exceptions import RedisError
from sqlalchemy import case, func, literal_column, or_, select, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.models import DeadLetterTask, Task
from app.queue import dequeue_task
from app.scheduler import enqueue_due_task, utc_now_naive


WORKER_ID = os.getenv("WORKER_ID", "worker-1")
STALE_TASK_TIMEOUT_SECONDS = 300

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


def _execute_task(task: Task) -> None:
    if task.name == "FAIL_TEST":
        raise ValueError("Simulated task processing failure")

    time.sleep(3)


def _record_dead_letter(
    db: Session,
    task: Task,
    retry_count: int,
    last_error: str,
    failed_at: datetime,
) -> None:
    failed_at = utc_now_naive(failed_at)
    statement = sqlite_insert(DeadLetterTask).values(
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
            "[%s] Could not queue %s task %s; the pending task will be "
            "recovered from the database.",
            WORKER_ID,
            reason,
            task_id,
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
            ).order_by(Task.updated_at, literal_column("rowid"))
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

        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

    for task_id in recovered_tasks:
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
                literal_column("rowid"),
            )
            .limit(1)
        )
    finally:
        db.close()


def process_task(task_id: str, now: datetime | None = None) -> None:
    db = SessionLocal()
    current_time = utc_now_naive(now)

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
        db.commit()

        if claim.rowcount != 1:
            logger.info(
                "[%s] Task %s is missing or already claimed; skipping.",
                WORKER_ID,
                task_id,
            )
            return

        task = db.get(Task, task_id)
        if task is None:
            logger.warning("[%s] Claimed task %s disappeared.", WORKER_ID, task_id)
            return

        claimed_retry_count = task.retry_count

        logger.info(
            "[%s] Processing task: %s",
            WORKER_ID,
            task.name,
        )

        try:
            _execute_task(task)
        except Exception as exc:
            db.rollback()
            task = db.get(Task, task_id)
            if task is None:
                logger.error(
                    "[%s] Task %s disappeared after processing failed.",
                    WORKER_ID,
                    task_id,
                )
                return

            next_retry_count = claimed_retry_count + 1
            retrying = next_retry_count <= task.max_retries

            if retrying:
                delay = 2**next_retry_count
                logger.warning(
                    "[%s] Task %s failed. Retry %s/%s in %s seconds.",
                    WORKER_ID,
                    task_id,
                    next_retry_count,
                    task.max_retries,
                    delay,
                )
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
                logger.warning(
                    "[%s] Task %s claim expired before its failure was saved.",
                    WORKER_ID,
                    task_id,
                )
                return

            if retrying:
                db.commit()
                _enqueue_task_safely(task_id, "retry")
            else:
                _record_dead_letter(
                    db,
                    task,
                    next_retry_count,
                    str(exc),
                    utc_now_naive(),
                )
                db.commit()
                logger.error(
                    "[%s] Task %s exhausted all retries.",
                    WORKER_ID,
                    task_id,
                )
            return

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
        db.commit()

        if result.rowcount != 1:
            logger.warning(
                "[%s] Task %s claim expired before completion was saved.",
                WORKER_ID,
                task_id,
            )
            return

        logger.info(
            "[%s] Task %s completed successfully.",
            WORKER_ID,
            task_id,
        )
    finally:
        db.close()


def start_worker() -> None:
    logger.info("[%s] Worker started.", WORKER_ID)

    while True:
        try:
            result = dequeue_task(timeout=5)
        except RedisError:
            logger.exception(
                "[%s] Redis is unavailable; checking the database for work.",
                WORKER_ID,
            )
            result = None

        try:
            _recover_stale_tasks()
            task_id = _next_pending_task_id()
            if task_id is not None:
                # Redis wakes a worker; the database chooses the next due task.
                process_task(task_id)
        except Exception:
            logger.exception(
                "[%s] Worker encountered a database or processing error.",
                WORKER_ID,
            )

        if result is None:
            time.sleep(3)


if __name__ == "__main__":
    start_worker()
