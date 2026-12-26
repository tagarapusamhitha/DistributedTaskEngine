import logging
import math
import os
import time
from datetime import datetime, timezone

from redis.exceptions import RedisError
from sqlalchemy import case, func, literal_column, or_, select, update
from sqlalchemy.orm import Session

from app.logging_config import configure_logging
from app.database import SessionLocal
from app.models import Task
from app.queue import enqueue_task


DEFAULT_POLL_INTERVAL_SECONDS = 1.0
DEFAULT_BATCH_SIZE = 100
SCHEDULER_POLL_INTERVAL_ENV = "SCHEDULER_POLL_INTERVAL_SECONDS"

logger = logging.getLogger(__name__)


def utc_now_naive(now: datetime | None = None) -> datetime:
    value = now if now is not None else datetime.now(timezone.utc)
    if value.tzinfo is None or value.utcoffset() is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _due_condition(now: datetime):
    return or_(Task.scheduled_at.is_(None), Task.scheduled_at <= now)


def _priority_order():
    return case(
        (Task.priority == "high", 0),
        (Task.priority == "medium", 1),
        (Task.priority == "low", 2),
        else_=3,
    )


def _fifo_order():
    return func.coalesce(Task.scheduled_at, Task.created_at), literal_column("rowid")


def enqueue_due_task(
    task_id: str,
    db: Session | None = None,
    now: datetime | None = None,
) -> bool:
    session = db if db is not None else SessionLocal()
    owns_session = db is None
    queue_claim_time = utc_now_naive(now)

    try:
        claim = session.execute(
            update(Task)
            .where(
                Task.task_id == task_id,
                Task.status == "pending",
                Task.enqueued_at.is_(None),
                _due_condition(queue_claim_time),
            )
            .values(
                enqueued_at=queue_claim_time,
                updated_at=func.current_timestamp(),
            )
        )

        if claim.rowcount != 1:
            session.commit()
            return False

        priority = session.scalar(
            select(Task.priority).where(Task.task_id == task_id)
        )
        if priority is None:
            raise RuntimeError(f"Task {task_id} disappeared during queue claim")

        session.commit()
        try:
            enqueue_task(task_id, priority)
        except Exception:
            session.rollback()
            try:
                session.execute(
                    update(Task)
                    .where(
                        Task.task_id == task_id,
                        Task.status == "pending",
                        Task.enqueued_at == queue_claim_time,
                    )
                    .values(
                        enqueued_at=None,
                        updated_at=func.current_timestamp(),
                    )
                )
                session.commit()
            except Exception:
                session.rollback()
                logger.exception(
                    "Could not release the queue claim for task %s.",
                    task_id,
                )
            raise

        return True
    except Exception:
        session.rollback()
        raise
    finally:
        if owns_session:
            session.close()


def schedule_due_tasks_once(
    now: datetime | None = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")

    current_time = utc_now_naive(now)
    db = SessionLocal()
    try:
        task_ids = db.scalars(
            select(Task.task_id)
            .where(
                Task.status == "pending",
                Task.enqueued_at.is_(None),
                _due_condition(current_time),
            )
            .order_by(_priority_order(), *_fifo_order())
            .limit(batch_size)
        ).all()
    finally:
        db.close()

    enqueued_count = 0
    for task_id in task_ids:
        try:
            if enqueue_due_task(task_id, now=current_time):
                enqueued_count += 1
        except (RedisError, ValueError):
            logger.exception(
                "Could not enqueue a due task; it remains recoverable.",
                extra={
                    "event": "scheduler.enqueue_failed",
                    "task_id": task_id,
                },
            )
    if enqueued_count:
        logger.info(
            "Scheduler queued due tasks.",
            extra={
                "event": "scheduler.tasks_enqueued",
                "task_count": enqueued_count,
            },
        )
    return enqueued_count


def _poll_interval(poll_interval_seconds: float | None) -> float:
    if poll_interval_seconds is None:
        raw_value = os.getenv(
            SCHEDULER_POLL_INTERVAL_ENV,
            str(DEFAULT_POLL_INTERVAL_SECONDS),
        )
        try:
            poll_interval_seconds = float(raw_value)
        except ValueError as exc:
            raise ValueError(
                f"{SCHEDULER_POLL_INTERVAL_ENV} must be a positive number"
            ) from exc

    if not math.isfinite(poll_interval_seconds) or poll_interval_seconds <= 0:
        raise ValueError("poll_interval_seconds must be a positive finite number")
    return poll_interval_seconds


def start_scheduler(poll_interval_seconds: float | None = None) -> None:
    configure_logging()
    interval = _poll_interval(poll_interval_seconds)
    logger.info(
        "Task scheduler started.",
        extra={
            "event": "scheduler.started",
            "delay_seconds": interval,
        },
    )

    while True:
        try:
            schedule_due_tasks_once()
        except Exception:
            logger.exception(
                "Scheduler iteration failed; it will retry.",
                extra={"event": "scheduler.iteration_failed"},
            )
        time.sleep(interval)


if __name__ == "__main__":
    start_scheduler()
