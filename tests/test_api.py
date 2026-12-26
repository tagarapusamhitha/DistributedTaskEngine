import pytest
from fastapi.testclient import TestClient
from redis.exceptions import RedisError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main as main_module, scheduler
from app.api import tasks as task_api
from app.database import Base, get_db
from app.main import app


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
