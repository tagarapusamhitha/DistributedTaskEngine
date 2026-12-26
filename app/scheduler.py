import logging
import math
import signal
import threading
from datetime import datetime, timedelta, timezone

from redis.exceptions import RedisError
from sqlalchemy import case, func, literal_column, or_, select, update
from sqlalchemy.orm import Session

from app.config import get_settings, settings
from app.database import SessionLocal
from app.logging_config import configure_logging
from app.models import Task
from app.queue import close_redis_client, enqueue_task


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


def _fifo_order(db: Session):
    insertion_order = (
        literal_column("rowid")
        if db.get_bind().dialect.name == "sqlite"
        else Task.task_id
    )
    return func.coalesce(Task.scheduled_at, Task.created_at), insertion_order


def enqueue_due_task(
    task_id: str,
    db: Session | None = None,
    now: datetime | None = None,
) -> bool:
    session = db if db is not None else SessionLocal()
    owns_session = db is None
    queue_claim_time = utc_now_naive(now)
    stale_before = queue_claim_time - timedelta(
        seconds=settings.enqueued_task_stale_timeout_seconds
    )

    try:
        claim = session.execute(
            update(Task)
            .where(
                Task.task_id == task_id,
                Task.status == "pending",
                or_(
                    Task.enqueued_at.is_(None),
                    Task.enqueued_at < stale_before,
                ),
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
    stale_before = current_time - timedelta(
        seconds=settings.enqueued_task_stale_timeout_seconds
    )
    try:
        task_ids = db.scalars(
            select(Task.task_id)
            .where(
                Task.status == "pending",
                or_(
                    Task.enqueued_at.is_(None),
                    Task.enqueued_at < stale_before,
                ),
                _due_condition(current_time),
            )
            .order_by(_priority_order(), *_fifo_order(db))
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
        poll_interval_seconds = get_settings().scheduler_poll_interval_seconds

    if not math.isfinite(poll_interval_seconds) or poll_interval_seconds <= 0:
        raise ValueError("poll_interval_seconds must be a positive finite number")
    return poll_interval_seconds


def start_scheduler(
    poll_interval_seconds: float | None = None,
    stop_event: threading.Event | None = None,
) -> None:
    configure_logging()
    interval = _poll_interval(poll_interval_seconds)
    scheduler_stop_event = stop_event or threading.Event()
    logger.info(
        "Task scheduler started.",
        extra={
            "event": "scheduler.started",
            "delay_seconds": interval,
        },
    )

    try:
        while not scheduler_stop_event.is_set():
            try:
                schedule_due_tasks_once(batch_size=settings.scheduler_batch_size)
            except Exception:
                logger.exception(
                    "Scheduler iteration failed; it will retry.",
                    extra={"event": "scheduler.iteration_failed"},
                )
            scheduler_stop_event.wait(interval)
    finally:
        close_redis_client()


def main() -> None:
    stop_event = threading.Event()
    original_handlers = {}

    def request_shutdown(signum, _frame) -> None:
        logger.info(
            "Scheduler shutdown requested.",
            extra={"event": "scheduler.shutdown_requested", "signal": signum},
        )
        stop_event.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        original_handlers[signum] = signal.signal(signum, request_shutdown)
    try:
        start_scheduler(stop_event=stop_event)
    finally:
        for signum, handler in original_handlers.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    main()
