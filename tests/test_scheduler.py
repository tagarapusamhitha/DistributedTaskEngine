from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock, Thread

import pytest
from redis.exceptions import RedisError
from sqlalchemy import URL, create_engine
from sqlalchemy.orm import Session, sessionmaker

from app import queue, worker
from app.database import Base
from app.models import Task
from app import scheduler


@pytest.fixture
def scheduler_sessions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[sessionmaker[Session]]:
    engine = create_engine(
        URL.create("sqlite", database=str(tmp_path / "scheduler.db")),
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=engine)
    test_sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr(scheduler, "SessionLocal", test_sessions)
    yield test_sessions
    engine.dispose()


def create_task(
    scheduler_sessions: sessionmaker[Session],
    name: str,
    priority: str = "medium",
    scheduled_at: datetime | None = None,
) -> str:
    with scheduler_sessions() as db:
        task = Task(
            name=name,
            priority=priority,
            scheduled_at=scheduled_at,
        )
        db.add(task)
        db.commit()
        return task.task_id


def load_task(scheduler_sessions: sessionmaker[Session], task_id: str) -> Task:
    with scheduler_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        return task


def test_future_tasks_are_not_enqueued_until_due(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    scheduled_at = now + timedelta(minutes=5)
    task_id = create_task(
        scheduler_sessions,
        "Scheduled task",
        priority="high",
        scheduled_at=scheduled_at,
    )
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    assert scheduler.schedule_due_tasks_once(now=now) == 0
    assert queued == []
    assert load_task(scheduler_sessions, task_id).enqueued_at is None

    assert scheduler.schedule_due_tasks_once(now=scheduled_at) == 1
    assert queued == [(task_id, "high")]


def test_due_tasks_are_scheduled_in_priority_order(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    low_task = create_task(scheduler_sessions, "Low", "low", now)
    medium_task = create_task(scheduler_sessions, "Medium", "medium", now)
    high_task = create_task(scheduler_sessions, "High", "high", now)
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    assert scheduler.schedule_due_tasks_once(now=now) == 3
    assert queued == [
        (high_task, "high"),
        (medium_task, "medium"),
        (low_task, "low"),
    ]


def test_due_tasks_keep_fifo_order_within_one_priority(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_ids = [
        create_task(
            scheduler_sessions,
            f"Task {index}",
            priority="medium",
            scheduled_at=now,
        )
        for index in range(3)
    ]
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    assert scheduler.schedule_due_tasks_once(now=now) == 3
    assert queued == [(task_id, "medium") for task_id in task_ids]


def test_scheduler_does_not_enqueue_a_task_repeatedly(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(scheduler_sessions, "Due task", scheduled_at=now)
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    assert scheduler.schedule_due_tasks_once(now=now) == 1
    assert scheduler.schedule_due_tasks_once(now=now) == 0
    assert queued == [(task_id, "medium")]


def test_concurrent_schedulers_only_claim_a_task_once(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(scheduler_sessions, "One due task", scheduled_at=now)
    queued: list[tuple[str, str]] = []
    queue_lock = Lock()

    def record_enqueue(task_id: str, priority: str) -> None:
        with queue_lock:
            queued.append((task_id, priority))

    monkeypatch.setattr(scheduler, "enqueue_task", record_enqueue)
    errors: list[Exception] = []

    def run_scheduler() -> None:
        try:
            scheduler.schedule_due_tasks_once(now=now)
        except Exception as exc:
            errors.append(exc)

    start = Thread(target=run_scheduler)
    second = Thread(target=run_scheduler)
    start.start()
    second.start()
    start.join(timeout=10)
    second.join(timeout=10)

    assert not start.is_alive()
    assert not second.is_alive()
    assert errors == []
    assert queued == [(task_id, "medium")]


def test_redis_failure_releases_task_for_a_later_scheduler_poll(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(scheduler_sessions, "Retry scheduling", scheduled_at=now)
    calls = 0

    def fail_once(_: str, __: str) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RedisError("Redis is unavailable")

    monkeypatch.setattr(scheduler, "enqueue_task", fail_once)

    assert scheduler.schedule_due_tasks_once(now=now) == 0
    assert load_task(scheduler_sessions, task_id).enqueued_at is None

    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )
    assert scheduler.schedule_due_tasks_once(now=now) == 1
    assert queued == [(task_id, "medium")]


def test_scheduler_reclaims_an_expired_enqueue_reservation(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(scheduler_sessions, "Expired reservation", scheduled_at=now)
    with scheduler_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        task.enqueued_at = now - timedelta(minutes=5)
        db.commit()

    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    assert scheduler.schedule_due_tasks_once(now=now) == 1
    assert queued == [(task_id, "medium")]
    assert load_task(scheduler_sessions, task_id).enqueued_at == now.replace(
        tzinfo=None
    )


def test_due_scheduled_task_flows_through_priority_queue_to_worker(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeRedis:
        def __init__(self) -> None:
            self.queues: dict[str, list[str]] = {}

        def lpush(self, key: str, task_id: str) -> None:
            self.queues.setdefault(key, []).insert(0, task_id)

        def brpop(
            self,
            keys: tuple[str, ...],
            timeout: int,
        ) -> tuple[str, str] | None:
            for key in keys:
                tasks = self.queues.get(key, [])
                if tasks:
                    return key, tasks.pop()
            return None

    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(
        scheduler_sessions,
        "Due high task",
        priority="high",
        scheduled_at=now,
    )
    monkeypatch.setattr(queue, "redis_client", FakeRedis())
    monkeypatch.setattr(worker, "SessionLocal", scheduler_sessions)
    monkeypatch.setattr(worker, "_execute_task", lambda _: None)

    assert scheduler.schedule_due_tasks_once(now=now) == 1
    queued_task = queue.dequeue_task()
    assert queued_task == (queue.HIGH_PRIORITY_QUEUE, task_id)

    worker.process_task(task_id, now=now)

    assert load_task(scheduler_sessions, task_id).status == "completed"


def test_scheduler_never_enqueues_cancelled_scheduled_tasks(
    scheduler_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(
        scheduler_sessions,
        "Cancelled future task",
        priority="high",
        scheduled_at=now,
    )
    with scheduler_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        task.status = "cancelled"
        db.commit()

    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    assert scheduler.schedule_due_tasks_once(now=now) == 0
    assert queued == []
    assert load_task(scheduler_sessions, task_id).enqueued_at is None
