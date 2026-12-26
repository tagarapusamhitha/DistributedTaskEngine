from threading import Barrier, Lock, Thread

import pytest

from app import queue


class InMemoryRedis:
    def __init__(self) -> None:
        self.lists: dict[str, list[str]] = {}
        self.popped: list[tuple[str, str]] = []
        self.lock = Lock()

    def lpush(self, key: str, value: str) -> None:
        with self.lock:
            self.lists.setdefault(key, []).insert(0, value)

    def brpop(self, keys: tuple[str, ...], timeout: int) -> tuple[str, str] | None:
        with self.lock:
            for key in keys:
                values = self.lists.get(key, [])
                if values:
                    value = values.pop()
                    self.popped.append((key, value))
                    return key, value
        return None

    def lrem(self, key: str, count: int, value: str) -> int:
        with self.lock:
            values = self.lists.get(key, [])
            original_length = len(values)
            if count == 0:
                self.lists[key] = [queued for queued in values if queued != value]
            else:
                remaining = list(values)
                for _ in range(abs(count)):
                    try:
                        index = (
                            remaining.index(value)
                            if count > 0
                            else len(remaining) - 1 - remaining[::-1].index(value)
                        )
                    except ValueError:
                        break
                    remaining.pop(index)
                self.lists[key] = remaining
            return original_length - len(self.lists.get(key, []))


@pytest.fixture
def fake_redis(monkeypatch: pytest.MonkeyPatch) -> InMemoryRedis:
    client = InMemoryRedis()
    monkeypatch.setattr(queue, "redis_client", client)
    return client


def test_dequeue_prefers_high_then_medium_then_low(fake_redis: InMemoryRedis) -> None:
    queue.enqueue_task("low-task", "low")
    queue.enqueue_task("medium-task", "medium")
    queue.enqueue_task("high-task", "high")

    assert queue.dequeue_task() == (queue.HIGH_PRIORITY_QUEUE, "high-task")
    assert queue.dequeue_task() == (queue.MEDIUM_PRIORITY_QUEUE, "medium-task")
    assert queue.dequeue_task() == (queue.LOW_PRIORITY_QUEUE, "low-task")


def test_queue_preserves_fifo_for_same_priority(fake_redis: InMemoryRedis) -> None:
    for task_id in ("first", "second", "third"):
        queue.enqueue_task(task_id, "high")

    assert [queue.dequeue_task() for _ in range(3)] == [
        (queue.HIGH_PRIORITY_QUEUE, "first"),
        (queue.HIGH_PRIORITY_QUEUE, "second"),
        (queue.HIGH_PRIORITY_QUEUE, "third"),
    ]


def test_multiple_consumers_take_high_priority_before_lower_priority(
    fake_redis: InMemoryRedis,
) -> None:
    queue.enqueue_task("high-task", "high")
    queue.enqueue_task("medium-task", "medium")
    queue.enqueue_task("low-task", "low")
    start = Barrier(3)
    results: list[tuple[str, str] | None] = []

    def consume() -> None:
        start.wait()
        results.append(queue.dequeue_task())

    consumers = [Thread(target=consume), Thread(target=consume)]
    for consumer in consumers:
        consumer.start()
    start.wait()
    for consumer in consumers:
        consumer.join(timeout=5)

    assert all(not consumer.is_alive() for consumer in consumers)
    assert fake_redis.popped == [
        (queue.HIGH_PRIORITY_QUEUE, "high-task"),
        (queue.MEDIUM_PRIORITY_QUEUE, "medium-task"),
    ]
    assert {result for result in results} == {
        (queue.HIGH_PRIORITY_QUEUE, "high-task"),
        (queue.MEDIUM_PRIORITY_QUEUE, "medium-task"),
    }


def test_enqueue_rejects_invalid_priority(fake_redis: InMemoryRedis) -> None:
    with pytest.raises(ValueError, match="Unsupported task priority"):
        queue.enqueue_task("task", "urgent")

    assert fake_redis.lists == {}


def test_remove_task_from_all_priority_queues_preserves_other_tasks(
    fake_redis: InMemoryRedis,
) -> None:
    for queue_name in queue.PRIORITY_QUEUE_NAMES:
        fake_redis.lpush(queue_name, "keep-me")
        fake_redis.lpush(queue_name, "cancel-me")
        fake_redis.lpush(queue_name, "cancel-me")

    queue.remove_task_from_queues("cancel-me")

    assert fake_redis.lists == {
        queue_name: ["keep-me"] for queue_name in queue.PRIORITY_QUEUE_NAMES
    }
