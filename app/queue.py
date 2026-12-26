
import os

import redis
from redis.exceptions import RedisError

from app.config import positive_float_setting

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
HIGH_PRIORITY_QUEUE = "distributed_task_queue:high"
MEDIUM_PRIORITY_QUEUE = "distributed_task_queue:medium"
LOW_PRIORITY_QUEUE = "distributed_task_queue:low"

QUEUE_NAMES_BY_PRIORITY = {
    "high": HIGH_PRIORITY_QUEUE,
    "medium": MEDIUM_PRIORITY_QUEUE,
    "low": LOW_PRIORITY_QUEUE,
}
PRIORITY_QUEUE_NAMES = (
    HIGH_PRIORITY_QUEUE,
    MEDIUM_PRIORITY_QUEUE,
    LOW_PRIORITY_QUEUE,
)

redis_client = redis.Redis.from_url(
    REDIS_URL,
    decode_responses=True,
    socket_connect_timeout=positive_float_setting(
        "REDIS_CONNECT_TIMEOUT_SECONDS",
        5.0,
    ),
    socket_timeout=positive_float_setting(
        "REDIS_SOCKET_TIMEOUT_SECONDS",
        15.0,
    ),
)


def enqueue_task(task_id: str, priority: str) -> None:
    """Add a task ID to its priority queue."""
    try:
        queue_name = QUEUE_NAMES_BY_PRIORITY[priority]
    except KeyError as exc:
        raise ValueError(f"Unsupported task priority: {priority}") from exc

    redis_client.lpush(queue_name, task_id)


def dequeue_task(timeout: int = 5) -> tuple[str, str] | None:
    """Pop from the highest-priority non-empty queue, preserving FIFO per queue."""
    return redis_client.brpop(PRIORITY_QUEUE_NAMES, timeout=timeout)


def remove_task_from_queues(task_id: str) -> None:
    """Remove every queued copy of a task without touching other task IDs."""
    failures: list[tuple[str, RedisError]] = []
    for queue_name in PRIORITY_QUEUE_NAMES:
        try:
            redis_client.lrem(queue_name, 0, task_id)
        except RedisError as exc:
            failures.append((queue_name, exc))

    if failures:
        failed_queues = ", ".join(queue_name for queue_name, _ in failures)
        raise RedisError(
            f"Could not remove task {task_id} from Redis queues: {failed_queues}"
        ) from failures[0][1]
