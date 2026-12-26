from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import RedisError
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main as main_module, scheduler
from app.api import tasks as task_api
from app.database import Base, get_db
from app.main import app
from app.models import IdempotencyRecord, Task
from app.schemas import TaskCreate
from app.services.task_service import (
    create_task_idempotently,
    task_payload_hash,
)


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch):
    test_engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    monkeypatch.setattr(main_module, "engine", test_engine)
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda _task_id, _priority: None,
    )
    monkeypatch.setattr(task_api, "remove_task_from_queues", lambda _task_id: None)
    TestingSessionLocal = sessionmaker(
        bind=test_engine,
        autoflush=False,
        autocommit=False,
    )
    Base.metadata.create_all(bind=test_engine)

    def override_get_db():
        db = TestingSessionLocal()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(app) as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()
        test_engine.dispose()


def test_create_and_get_task(client: TestClient) -> None:
    response = client.post(
        "/tasks",
        json={
            "name": "Send report",
            "description": "Prepare the weekly report",
            "priority": "high",
        },
    )

    assert response.status_code == 201
    created = response.json()
    assert created["name"] == "Send report"
    assert created["description"] == "Prepare the weekly report"
    assert created["status"] == "pending"
    assert created["priority"] == "high"
    assert created["scheduled_at"] is None
    assert created["task_id"]
    assert created["created_at"]
    assert created["updated_at"]

    get_response = client.get(f"/tasks/{created['task_id']}")
    assert get_response.status_code == 200
    assert get_response.json() == created


def test_create_task_is_preserved_when_redis_is_unavailable(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_enqueue(*_: str) -> None:
        raise RedisError("Redis is unavailable")

    monkeypatch.setattr(scheduler, "enqueue_task", fail_enqueue)

    response = client.post("/tasks", json={"name": "Save during outage"})

    assert response.status_code == 201
    created = response.json()
    assert created["status"] == "pending"

    get_response = client.get(f"/tasks/{created['task_id']}")
    assert get_response.status_code == 200
    assert get_response.json()["status"] == "pending"


def test_idempotency_key_returns_original_task_without_duplicate(
    client: TestClient,
) -> None:
    payload = {"name": "Idempotent task", "priority": "high"}
    headers = {"Idempotency-Key": "request-123"}

    first = client.post("/tasks", json=payload, headers=headers)
    replay = client.post("/tasks", json=payload, headers=headers)

    assert first.status_code == 201
    assert replay.status_code == 200
    assert replay.json()["task_id"] == first.json()["task_id"]
    assert len(client.get("/tasks").json()) == 1


@pytest.mark.parametrize(
    "changed_payload",
    [
        {
            "name": "Different name",
            "priority": "medium",
            "scheduled_at": "2099-01-01T09:00:00Z",
        },
        {
            "name": "Original name",
            "priority": "low",
            "scheduled_at": "2099-01-01T09:00:00Z",
        },
        {
            "name": "Original name",
            "scheduled_at": "2099-01-01T10:00:00Z",
        },
    ],
)
def test_idempotency_key_rejects_different_payload(
    client: TestClient,
    changed_payload: dict[str, str],
) -> None:
    headers = {"Idempotency-Key": "same-key"}
    client.post(
        "/tasks",
        json={
            "name": "Original name",
            "priority": "medium",
            "scheduled_at": "2099-01-01T09:00:00Z",
        },
        headers=headers,
    )

    response = client.post("/tasks", json=changed_payload, headers=headers)

    assert response.status_code == 409
    assert len(client.get("/tasks").json()) == 1


def test_idempotency_key_normalizes_equivalent_scheduled_timestamps(
    client: TestClient,
) -> None:
    headers = {"Idempotency-Key": "timezone-equivalent"}
    first = client.post(
        "/tasks",
        json={
            "name": "Scheduled idempotent task",
            "scheduled_at": "2099-01-01T14:30:00+05:30",
        },
        headers=headers,
    )
    replay = client.post(
        "/tasks",
        json={
            "name": "Scheduled idempotent task",
            "scheduled_at": "2099-01-01T09:00:00Z",
        },
        headers=headers,
    )

    assert first.status_code == 201
    assert replay.status_code == 200
    assert replay.json()["task_id"] == first.json()["task_id"]


def test_requests_without_key_and_different_keys_create_separate_tasks(
    client: TestClient,
) -> None:
    payload = {"name": "Same request"}
    no_key_first = client.post("/tasks", json=payload)
    no_key_second = client.post("/tasks", json=payload)
    keyed_first = client.post(
        "/tasks",
        json=payload,
        headers={"Idempotency-Key": "first-key"},
    )
    keyed_second = client.post(
        "/tasks",
        json=payload,
        headers={"Idempotency-Key": "second-key"},
    )

    responses = [no_key_first, no_key_second, keyed_first, keyed_second]
    assert all(response.status_code == 201 for response in responses)
    assert len({response.json()["task_id"] for response in responses}) == 4
    assert len(client.get("/tasks").json()) == 4


@pytest.mark.parametrize("key", ["", "   ", "x" * 256])
def test_create_task_rejects_invalid_idempotency_keys(
    client: TestClient,
    key: str,
) -> None:
    response = client.post(
        "/tasks",
        json={"name": "Invalid key"},
        headers={"Idempotency-Key": key},
    )

    assert response.status_code == 422
    assert client.get("/tasks").json() == []


@pytest.mark.parametrize("priority", ["high", "medium", "low"])
def test_idempotency_replay_preserves_each_priority(
    client: TestClient,
    priority: str,
) -> None:
    payload = {
        "name": f"{priority} priority task",
        "priority": priority,
        "scheduled_at": "2099-01-01T09:00:00Z",
    }
    headers = {"Idempotency-Key": f"key-{priority}"}

    first = client.post("/tasks", json=payload, headers=headers)
    replay = client.post("/tasks", json=payload, headers=headers)

    assert first.status_code == 201
    assert replay.status_code == 200
    assert replay.json()["priority"] == priority
    assert replay.json()["task_id"] == first.json()["task_id"]


def test_idempotency_history_survives_cancellation_and_deletion(
    client: TestClient,
) -> None:
    payload = {"name": "Persistent idempotency history"}
    headers = {"Idempotency-Key": "persistent-key"}
    created = client.post("/tasks", json=payload, headers=headers).json()

    cancelled = client.post(f"/tasks/{created['task_id']}/cancel")
    replay_after_cancel = client.post("/tasks", json=payload, headers=headers)
    assert cancelled.status_code == 200
    assert replay_after_cancel.status_code == 200
    assert replay_after_cancel.json()["status"] == "cancelled"

    deleted = client.delete(f"/tasks/{created['task_id']}")
    replay_after_delete = client.post("/tasks", json=payload, headers=headers)
    changed_payload = client.post(
        "/tasks",
        json={"name": "Different payload"},
        headers=headers,
    )

    assert deleted.status_code == 204
    assert replay_after_delete.status_code == 410
    assert changed_payload.status_code == 409
    assert client.get("/tasks").json() == []


def test_redis_failure_then_idempotency_replay_does_not_duplicate_task(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_enqueue(*_: str) -> None:
        raise RedisError("Redis is unavailable")

    monkeypatch.setattr(scheduler, "enqueue_task", fail_enqueue)
    payload = {"name": "Persist through Redis failure"}
    headers = {"Idempotency-Key": "redis-retry"}

    first = client.post("/tasks", json=payload, headers=headers)
    replay = client.post("/tasks", json=payload, headers=headers)

    assert first.status_code == 201
    assert replay.status_code == 200
    assert replay.json()["task_id"] == first.json()["task_id"]
    assert len(client.get("/tasks").json()) == 1


def test_concurrent_idempotent_creations_share_one_task(tmp_path: Path) -> None:
    test_engine = create_engine(
        f"sqlite:///{tmp_path / 'concurrent-idempotency.db'}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(bind=test_engine)
    TestingSessionLocal = sessionmaker(
        bind=test_engine,
        autoflush=False,
        autocommit=False,
    )
    task_data = TaskCreate(name="Concurrent task")
    payload_hash = task_payload_hash(task_data)
    barrier = Barrier(8)

    def submit_same_key() -> tuple[str, bool]:
        with TestingSessionLocal() as db:
            barrier.wait()
            result = create_task_idempotently(
                db,
                task_data,
                "concurrent-key",
                payload_hash,
            )
            assert result.task is not None
            return result.task.task_id, result.created

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _: submit_same_key(), range(8)))

    task_ids = {task_id for task_id, _ in results}
    assert len(task_ids) == 1
    assert sum(created for _, created in results) == 1

    with TestingSessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(Task)) == 1
        assert (
            db.scalar(select(func.count()).select_from(IdempotencyRecord)) == 1
        )
    test_engine.dispose()


def test_create_task_uses_database_priority_for_queue(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    response = client.post(
        "/tasks",
        json={"name": "High priority", "priority": "high"},
    )

    assert response.status_code == 201
    assert queued == [(response.json()["task_id"], "high")]


def test_future_scheduled_task_is_not_enqueued_early(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queued: list[tuple[str, str]] = []
    monkeypatch.setattr(
        scheduler,
        "enqueue_task",
        lambda task_id, priority: queued.append((task_id, priority)),
    )

    response = client.post(
        "/tasks",
        json={
            "name": "Future task",
            "priority": "medium",
            "scheduled_at": "2099-01-01T14:30:00+05:30",
        },
    )

    assert response.status_code == 201
    assert response.json()["scheduled_at"] == "2099-01-01T09:00:00Z"
    assert queued == []


@pytest.mark.parametrize(
    "scheduled_at",
    ["not-a-datetime", "2027-01-01T09:00:00"],
)
def test_create_task_rejects_invalid_scheduled_at(
    client: TestClient,
    scheduled_at: str,
) -> None:
    response = client.post(
        "/tasks",
        json={"name": "Invalid time", "scheduled_at": scheduled_at},
    )

    assert response.status_code == 422


def test_list_tasks(client: TestClient) -> None:
    client.post("/tasks", json={"name": "First task"})
    client.post("/tasks", json={"name": "Second task"})

    response = client.get("/tasks")

    assert response.status_code == 200
    assert {task["name"] for task in response.json()} == {
        "First task",
        "Second task",
    }


@pytest.mark.parametrize(
    "payload",
    [
        {"name": " "},
        {"name": "Valid name", "priority": "urgent"},
    ],
)
def test_create_task_rejects_invalid_input(
    client: TestClient,
    payload: dict[str, str],
) -> None:
    response = client.post("/tasks", json=payload)

    assert response.status_code == 422


def test_get_missing_task_returns_404(client: TestClient) -> None:
    response = client.get("/tasks/not-a-task")

    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


def test_delete_task(client: TestClient) -> None:
    created = client.post("/tasks", json={"name": "Remove me"}).json()

    response = client.delete(f"/tasks/{created['task_id']}")

    assert response.status_code == 204
    assert client.get(f"/tasks/{created['task_id']}").status_code == 404


def test_delete_missing_task_returns_404(client: TestClient) -> None:
    response = client.delete("/tasks/not-a-task")

    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


def test_cancel_pending_task(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    removed: list[str] = []
    monkeypatch.setattr(task_api, "remove_task_from_queues", removed.append)
    created = client.post("/tasks", json={"name": "Cancel me"}).json()

    response = client.post(f"/tasks/{created['task_id']}/cancel")

    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"
    assert removed == [created["task_id"]]


def test_cancel_future_scheduled_task(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    removed: list[str] = []
    monkeypatch.setattr(task_api, "remove_task_from_queues", removed.append)
    created = client.post(
        "/tasks",
        json={
            "name": "Cancel future task",
            "scheduled_at": "2099-01-01T09:00:00Z",
        },
    ).json()

    response = client.post(f"/tasks/{created['task_id']}/cancel")

    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"
    assert response.json()["scheduled_at"] == "2099-01-01T09:00:00Z"
    assert removed == [created["task_id"]]


@pytest.mark.parametrize("priority", ["high", "medium", "low"])
def test_cancel_pending_task_at_each_priority(
    client: TestClient,
    priority: str,
) -> None:
    created = client.post(
        "/tasks",
        json={"name": f"Cancel {priority}", "priority": priority},
    ).json()

    response = client.post(f"/tasks/{created['task_id']}/cancel")

    assert response.status_code == 200
    assert response.json()["priority"] == priority
    assert response.json()["status"] == "cancelled"


def test_cancel_missing_task_returns_404(client: TestClient) -> None:
    response = client.post("/tasks/missing-task/cancel")

    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


@pytest.mark.parametrize("task_status", ["in_progress", "completed", "cancelled"])
def test_cannot_cancel_task_that_is_not_pending(
    client: TestClient,
    task_status: str,
) -> None:
    created = client.post(
        "/tasks",
        json={"name": "Not pending", "status": task_status},
    ).json()

    response = client.post(f"/tasks/{created['task_id']}/cancel")

    assert response.status_code == 409
    assert response.json() == {
        "detail": "Task cannot be cancelled in its current state"
    }
