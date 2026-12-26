from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier, Event, Thread

import pytest
from redis.exceptions import RedisError
from sqlalchemy import URL, create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker

from app import scheduler
from app.database import Base
from app.models import DeadLetterTask, Task, TaskExecution, WorkerRecord
from app.services import task_service
from app import worker


@pytest.fixture
def worker_sessions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[sessionmaker[Session]]:
    engine = create_engine(
        URL.create("sqlite", database=str(tmp_path / "worker.db")),
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=engine)
    test_sessions = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    monkeypatch.setattr(worker, "SessionLocal", test_sessions)
    monkeypatch.setattr(worker, "engine", engine)
    monkeypatch.setattr(scheduler, "SessionLocal", test_sessions)
    yield test_sessions
    engine.dispose()


def create_task(
    worker_sessions: sessionmaker[Session],
    name: str,
    max_retries: int = 3,
    priority: str = "medium",
    scheduled_at: datetime | None = None,
    status: str = "pending",
) -> str:
    with worker_sessions() as db:
        task = Task(
            name=name,
            max_retries=max_retries,
            priority=priority,
            scheduled_at=scheduled_at,
            status=status,
        )
        db.add(task)
        db.commit()
        return task.task_id


def load_task(worker_sessions: sessionmaker[Session], task_id: str) -> Task:
    with worker_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        return task


def load_dead_letter_task(
    worker_sessions: sessionmaker[Session],
    task_id: str,
) -> DeadLetterTask | None:
    with worker_sessions() as db:
        return db.get(DeadLetterTask, task_id)


def test_successful_task_is_completed(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Successful task")
    monkeypatch.setattr(worker, "WORKER_ID", "worker-success-test")
    worker._register_worker()
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)

    worker.process_task(task_id)

    task = load_task(worker_sessions, task_id)
    assert task.status == "completed"
    assert task.retry_count == 0
    assert task.last_error is None
    assert load_dead_letter_task(worker_sessions, task_id) is None
    with worker_sessions() as db:
        execution = db.scalar(
            select(TaskExecution).where(TaskExecution.task_id == task_id)
        )
        worker_record = db.get(WorkerRecord, "worker-success-test")
    assert execution is not None
    assert execution.outcome == "succeeded"
    assert execution.duration_ms is not None
    assert worker_record is not None
    assert worker_record.status == "idle"
    assert worker_record.current_task_id is None
    assert worker_record.completed_task_count == 1
    assert worker_record.failed_task_count == 0
    assert worker_record.total_processed_task_count == 1


def test_worker_registration_is_idempotent_and_workers_are_independent(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker, "WORKER_ID", "worker-a")
    worker._register_worker()
    with worker_sessions() as db:
        record = db.get(WorkerRecord, "worker-a")
        assert record is not None
        record.completed_task_count = 3
        record.total_processed_task_count = 4
        db.commit()

    worker._register_worker()
    monkeypatch.setattr(worker, "WORKER_ID", "worker-b")
    worker._register_worker()

    with worker_sessions() as db:
        worker_a = db.get(WorkerRecord, "worker-a")
        worker_b = db.get(WorkerRecord, "worker-b")
        count = db.scalar(select(func.count()).select_from(WorkerRecord))
    assert worker_a is not None and worker_b is not None
    assert worker_a.completed_task_count == 3
    assert worker_a.total_processed_task_count == 4
    assert worker_b.worker_id == "worker-b"
    assert count == 2


def test_worker_heartbeat_updates_status_and_current_task(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker, "WORKER_ID", "heartbeat-worker")
    worker._register_worker()
    worker._set_local_worker_state("active", "heartbeat-task")

    worker._heartbeat_once()

    with worker_sessions() as db:
        record = db.get(WorkerRecord, "heartbeat-worker")
    assert record is not None
    assert record.status == "active"
    assert record.current_task_id == "heartbeat-task"
    assert record.last_heartbeat_at is not None


def test_active_worker_heartbeat_renews_task_lease(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Long-running task", status="in_progress")
    stale_timestamp = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
        minutes=10
    )
    with worker_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        task.updated_at = stale_timestamp
        db.commit()

    monkeypatch.setattr(worker, "WORKER_ID", "lease-renewal-worker")
    worker._register_worker()
    worker._set_local_worker_state("active", task_id)

    worker._heartbeat_once()
    worker._recover_stale_tasks()

    task = load_task(worker_sessions, task_id)
    assert task.status == "in_progress"
    assert task.retry_count == 0
    assert task.updated_at > stale_timestamp


def test_worker_shutdown_marks_registry_record_offline(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker, "WORKER_ID", "shutdown-worker")
    monkeypatch.setattr(worker, "worker_heartbeat_interval", lambda: 0.01)
    stop_event = Event()
    stop_event.set()

    worker.start_worker(stop_event)

    with worker_sessions() as db:
        record = db.get(WorkerRecord, "shutdown-worker")
    assert record is not None
    assert record.status == "offline"
    assert record.current_task_id is None


def test_worker_shutdown_does_not_claim_a_dequeued_task(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Pending at shutdown")
    stop_event = Event()
    processed: list[str] = []
    monkeypatch.setattr(worker, "WORKER_ID", "shutdown-before-claim")

    def dequeue_then_stop(timeout: int):
        assert timeout > 0
        with worker_sessions() as db:
            task = db.get(Task, task_id)
            assert task is not None
            task.enqueued_at = datetime.now(timezone.utc).replace(tzinfo=None)
            db.commit()
        stop_event.set()
        return "distributed_task_queue:medium", task_id

    monkeypatch.setattr(worker, "dequeue_task", dequeue_then_stop)
    monkeypatch.setattr(worker, "_execute_task", lambda task: processed.append(task.task_id))

    worker.start_worker(stop_event)

    task = load_task(worker_sessions, task_id)
    assert task.status == "pending"
    assert task.enqueued_at is None
    assert processed == []


def test_failed_task_succeeds_after_one_retry(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Temporary failure", priority="high")
    attempts = 0
    delays: list[int] = []
    queued: list[tuple[str, str]] = []

    def fail_once(_: Task) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ValueError("temporary error")

    monkeypatch.setattr(worker, "_execute_task", fail_once)
    monkeypatch.setattr(worker.time, "sleep", delays.append)
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    worker.process_task(task_id)
    after_failure = load_task(worker_sessions, task_id)

    assert after_failure.status == "pending"
    assert after_failure.retry_count == 1
    assert after_failure.last_error == "temporary error"
    assert delays == [2]
    assert queued == [(task_id, "high")]
    assert load_dead_letter_task(worker_sessions, task_id) is None

    worker.process_task(task_id)
    after_retry = load_task(worker_sessions, task_id)

    assert after_retry.status == "completed"
    assert after_retry.retry_count == 1
    assert after_retry.last_error == "temporary error"


def test_task_fails_after_three_retries(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "FAIL_TEST")
    delays: list[int] = []
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(worker.time, "sleep", delays.append)
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    observed_statuses: list[str] = []
    for _ in range(4):
        worker.process_task(task_id)
        observed_statuses.append(load_task(worker_sessions, task_id).status)

    task = load_task(worker_sessions, task_id)
    assert observed_statuses == ["pending", "pending", "pending", "failed"]
    assert task.retry_count == 4
    assert task.last_error == "Simulated task processing failure"
    assert delays == [2, 4, 8]
    assert queued == [(task_id, "medium")] * 3
    dead_letter_task = load_dead_letter_task(worker_sessions, task_id)
    assert dead_letter_task is not None
    assert dead_letter_task.task_id == task_id
    assert dead_letter_task.last_error == task.last_error
    assert dead_letter_task.retry_count == task.retry_count
    assert dead_letter_task.priority == task.priority
    assert dead_letter_task.failure_count == 1


def test_stale_task_exhaustion_is_recorded_in_dead_letter_queue(
    worker_sessions: sessionmaker[Session],
) -> None:
    task_id = create_task(worker_sessions, "Stale terminal task", max_retries=0)
    with worker_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        task.status = "in_progress"
        task.updated_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
            minutes=10
        )
        db.commit()

    worker._recover_stale_tasks()

    task = load_task(worker_sessions, task_id)
    dead_letter_task = load_dead_letter_task(worker_sessions, task_id)
    assert task.status == "failed"
    assert task.retry_count == 1
    assert dead_letter_task is not None
    assert dead_letter_task.last_error == (
        "Worker lease expired before task completion"
    )
    assert dead_letter_task.retry_count == 1


def test_terminal_failure_and_dead_letter_record_roll_back_together(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Database failure", max_retries=0)
    record_dead_letter = worker._record_dead_letter
    monkeypatch.setattr(
        worker,
        "_execute_task",
        lambda _: (_ for _ in ()).throw(ValueError("permanent failure")),
    )
    monkeypatch.setattr(
        worker,
        "_record_dead_letter",
        lambda *_: (_ for _ in ()).throw(RuntimeError("database write failed")),
    )

    with pytest.raises(RuntimeError, match="database write failed"):
        worker.process_task(task_id)

    task = load_task(worker_sessions, task_id)
    assert task.status == "in_progress"
    assert load_dead_letter_task(worker_sessions, task_id) is None
    monkeypatch.setattr(worker, "_record_dead_letter", record_dead_letter)

    with worker_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        task.updated_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
            minutes=10
        )
        db.commit()
    worker._recover_stale_tasks()

    assert load_task(worker_sessions, task_id).status == "failed"
    assert load_dead_letter_task(worker_sessions, task_id) is not None


def test_concurrent_workers_create_one_dead_letter_record(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Concurrent terminal failure", max_retries=0)
    started = Event()
    release = Event()
    executions = 0

    def fail_after_release(_: Task) -> None:
        nonlocal executions
        executions += 1
        started.set()
        assert release.wait(timeout=5)
        raise ValueError("permanent failure")

    monkeypatch.setattr(worker, "_execute_task", fail_after_release)
    first_worker = Thread(target=worker.process_task, args=(task_id,))
    first_worker.start()
    assert started.wait(timeout=5)

    second_worker = Thread(target=worker.process_task, args=(task_id,))
    second_worker.start()
    second_worker.join(timeout=5)

    try:
        assert not second_worker.is_alive()
        assert executions == 1
    finally:
        release.set()
        first_worker.join(timeout=5)

    assert not first_worker.is_alive()
    assert load_task(worker_sessions, task_id).status == "failed"
    assert load_dead_letter_task(worker_sessions, task_id) is not None
    with worker_sessions() as db:
        count = db.scalar(
            select(func.count()).select_from(DeadLetterTask).where(
                DeadLetterTask.task_id == task_id
            )
        )
    assert count == 1


def test_redrive_reuses_dead_letter_record_if_task_fails_again(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Fail after redrive", max_retries=0)
    failures = iter(("first terminal error", "second terminal error"))

    def fail_with_next_error(_: Task) -> None:
        raise ValueError(next(failures))

    monkeypatch.setattr(worker, "_execute_task", fail_with_next_error)
    worker.process_task(task_id)
    first_record = load_dead_letter_task(worker_sessions, task_id)
    assert first_record is not None
    first_failed_at = first_record.first_failed_at

    with worker_sessions() as db:
        retry_result = task_service.retry_dead_letter_task(db, task_id)
    assert retry_result.state == "retried"

    worker.process_task(task_id)
    latest_record = load_dead_letter_task(worker_sessions, task_id)
    assert latest_record is not None
    assert latest_record.last_error == "second terminal error"
    assert latest_record.failure_count == 2
    assert latest_record.first_failed_at == first_failed_at
    assert latest_record.resolved_at is None
    with worker_sessions() as db:
        count = db.scalar(
            select(func.count()).select_from(DeadLetterTask).where(
                DeadLetterTask.task_id == task_id
            )
        )
    assert count == 1


def test_dead_letter_record_survives_database_reopen(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database_path = tmp_path / "restart.db"
    first_engine = create_engine(
        URL.create("sqlite", database=str(database_path)),
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=first_engine)
    first_sessions = sessionmaker(bind=first_engine, autoflush=False, autocommit=False)
    monkeypatch.setattr(worker, "SessionLocal", first_sessions)
    with first_sessions() as db:
        task = Task(name="Persisted DLQ task", max_retries=0)
        db.add(task)
        db.commit()
        task_id = task.task_id

    monkeypatch.setattr(
        worker,
        "_execute_task",
        lambda _: (_ for _ in ()).throw(ValueError("persist this error")),
    )
    worker.process_task(task_id)
    first_engine.dispose()

    second_engine = create_engine(
        URL.create("sqlite", database=str(database_path)),
        connect_args={"check_same_thread": False},
    )
    second_sessions = sessionmaker(bind=second_engine, autoflush=False, autocommit=False)
    with second_sessions() as db:
        dead_letter_task = db.get(DeadLetterTask, task_id)
        assert dead_letter_task is not None
        assert dead_letter_task.last_error == "persist this error"
        assert dead_letter_task.retry_count == 1
    second_engine.dispose()


def test_concurrent_workers_only_claim_task_once(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Concurrent task")
    processing_started = Event()
    allow_completion = Event()
    calls = 0

    def hold_task(_: Task) -> None:
        nonlocal calls
        calls += 1
        processing_started.set()
        assert allow_completion.wait(timeout=5)

    monkeypatch.setattr(worker, "_execute_task", hold_task)

    first_worker = Thread(target=worker.process_task, args=(task_id,))
    first_worker.start()
    assert processing_started.wait(timeout=5)

    second_worker = Thread(target=worker.process_task, args=(task_id,))
    second_worker.start()
    second_worker.join(timeout=5)

    try:
        assert not second_worker.is_alive()
        assert calls == 1
        assert load_task(worker_sessions, task_id).status == "in_progress"
    finally:
        allow_completion.set()
        first_worker.join(timeout=5)

    assert not first_worker.is_alive()
    assert load_task(worker_sessions, task_id).status == "completed"


def test_stale_claim_is_recovered_after_worker_crash(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Interrupted task", priority="high")
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )
    with worker_sessions() as db:
        task = db.get(Task, task_id)
        assert task is not None
        task.status = "in_progress"
        task.updated_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
            minutes=10
        )
        db.commit()

    worker._recover_stale_tasks()

    task = load_task(worker_sessions, task_id)
    assert task.status == "pending"
    assert task.retry_count == 1
    assert task.last_error == "Worker lease expired before task completion"
    assert worker._next_pending_task_id() == task_id
    assert queued == [(task_id, "high")]


def test_database_recovery_selects_higher_priority_first(
    worker_sessions: sessionmaker[Session],
) -> None:
    create_task(worker_sessions, "Low task", priority="low")
    create_task(worker_sessions, "Medium task", priority="medium")
    high_task_id = create_task(worker_sessions, "High task", priority="high")

    assert worker._next_pending_task_id() == high_task_id


def test_future_task_cannot_be_claimed_early(
    worker_sessions: sessionmaker[Session],
) -> None:
    future_time = datetime(2099, 1, 1, tzinfo=timezone.utc)
    task_id = create_task(
        worker_sessions,
        "Not due yet",
        scheduled_at=future_time,
    )

    worker.process_task(
        task_id,
        now=datetime(2098, 12, 31, tzinfo=timezone.utc),
    )

    task = load_task(worker_sessions, task_id)
    assert task.status == "pending"
    assert task.enqueued_at is None


def test_worker_skips_cancelled_task(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Already cancelled", status="cancelled")
    executed: list[str] = []
    monkeypatch.setattr(worker, "_execute_task", lambda task: executed.append(task.task_id))

    worker.process_task(task_id)

    assert load_task(worker_sessions, task_id).status == "cancelled"
    assert executed == []


def test_cancellation_clears_enqueued_reservation(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Reserved task")
    monkeypatch.setattr(scheduler, "enqueue_task", lambda *_: None)
    assert scheduler.enqueue_due_task(task_id) is True
    assert load_task(worker_sessions, task_id).enqueued_at is not None

    with worker_sessions() as db:
        task, cancelled = task_service.cancel_pending_task(db, task_id)

    assert cancelled is True
    assert task is not None
    assert task.status == "cancelled"
    assert task.enqueued_at is None


def test_cancellation_racing_worker_claim_never_executes_cancelled_task(
    worker_sessions: sessionmaker[Session],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Cancel versus claim")
    start = Barrier(3)
    finish_task = Event()
    executions: list[str] = []
    cancellation_results: list[tuple[Task | None, bool]] = []

    def execute(task: Task) -> None:
        executions.append(task.task_id)
        assert finish_task.wait(timeout=5)

    def cancel() -> None:
        with worker_sessions() as db:
            start.wait()
            cancellation_results.append(
                task_service.cancel_pending_task(db, task_id)
            )

    def process() -> None:
        start.wait()
        worker.process_task(task_id)

    monkeypatch.setattr(worker, "_execute_task", execute)
    cancellation_thread = Thread(target=cancel)
    worker_thread = Thread(target=process)
    cancellation_thread.start()
    worker_thread.start()
    start.wait()
    cancellation_thread.join(timeout=5)

    try:
        assert not cancellation_thread.is_alive()
        finish_task.set()
        worker_thread.join(timeout=5)
    finally:
        finish_task.set()
        worker_thread.join(timeout=5)

    assert not worker_thread.is_alive()
    final_task = load_task(worker_sessions, task_id)
    assert len(cancellation_results) == 1
    if final_task.status == "cancelled":
        assert cancellation_results[0][1] is True
        assert executions == []
    else:
        assert final_task.status == "completed"
        assert cancellation_results[0][1] is False
        assert executions == [task_id]


def test_retry_enqueue_failure_leaves_task_recoverable(
    worker_sessions,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task_id = create_task(worker_sessions, "Retry queue outage")
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)

    def fail_enqueue(*_: str) -> None:
        raise RedisError("Redis is unavailable")

    def fail_task(_: Task) -> None:
        raise ValueError("temporary error")

    monkeypatch.setattr(scheduler, "enqueue_task", fail_enqueue)
    monkeypatch.setattr(worker, "_execute_task", fail_task)

    worker.process_task(task_id)

    task = load_task(worker_sessions, task_id)
    assert task.status == "pending"
    assert task.retry_count == 1
    assert worker._next_pending_task_id() == task_id
