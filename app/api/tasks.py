
import logging
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from redis.exceptions import RedisError
from sqlalchemy.orm import Session

from app.database import get_db
from app.queue import remove_task_from_queues
from app.scheduler import enqueue_due_task
from app.schemas import TaskCreate, TaskRead
from app.services import task_service


router = APIRouter()
DbSession = Annotated[Session, Depends(get_db)]
logger = logging.getLogger(__name__)
MAX_IDEMPOTENCY_KEY_LENGTH = 255


def _normalize_idempotency_key(key: str | None) -> str | None:
    if key is None:
        return None

    normalized_key = key.strip()
    if not normalized_key:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Idempotency-Key must not be empty",
        )
    if len(normalized_key) > MAX_IDEMPOTENCY_KEY_LENGTH:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=(
                "Idempotency-Key must be at most "
                f"{MAX_IDEMPOTENCY_KEY_LENGTH} characters"
            ),
        )
    return normalized_key


@router.post("", response_model=TaskRead, status_code=status.HTTP_201_CREATED)
def create_task(
    task: TaskCreate,
    response: Response,
    db: DbSession,
    idempotency_key: Annotated[
        str | None,
        Header(alias="Idempotency-Key"),
    ] = None,
) -> TaskRead:
    normalized_key = _normalize_idempotency_key(idempotency_key)

    if normalized_key is None:
        created_task = task_service.create_task(db, task)
        is_new_task = True
    else:
        outcome = task_service.create_task_idempotently(
            db,
            task,
            normalized_key,
            task_service.task_payload_hash(task),
        )
        if not outcome.payload_matches:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Idempotency-Key was already used with a different payload",
            )
        if outcome.task is None:
            raise HTTPException(
                status_code=status.HTTP_410_GONE,
                detail=(
                    "The task for this Idempotency-Key was deleted; "
                    "use a new key"
                ),
            )
        created_task = outcome.task
        is_new_task = outcome.created

    if normalized_key is not None:
        response.status_code = (
            status.HTTP_201_CREATED if is_new_task else status.HTTP_200_OK
        )

    logger.info(
        "Task creation request completed.",
        extra={
            "event": "task.created" if is_new_task else "task.idempotency_replayed",
            "task_id": created_task.task_id,
            "priority": created_task.priority,
        },
    )

    try:
        enqueue_due_task(created_task.task_id, db=db)
    except RedisError as exc:
        logger.warning(
            "Task %s was saved but could not be queued; "
            "the scheduler will recover it from the database.",
            created_task.task_id,
            exc_info=exc,
        )

    return created_task


@router.get("", response_model=list[TaskRead])
def list_tasks(db: DbSession) -> list[TaskRead]:
    return task_service.list_tasks(db)


@router.get("/{task_id}", response_model=TaskRead)
def read_task(task_id: str, db: DbSession) -> TaskRead:
    task = task_service.get_task(db, task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Task not found",
        )
    return task


@router.delete("/{task_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_task(task_id: str, db: DbSession) -> Response:
    if not task_service.delete_task(db, task_id):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Task not found",
        )
    logger.info(
        "Task deleted.",
        extra={"event": "task.deleted", "task_id": task_id},
    )
    try:
        remove_task_from_queues(task_id)
    except RedisError as exc:
        logger.warning(
            "Task %s was deleted from the database but Redis cleanup failed.",
            task_id,
            exc_info=exc,
        )
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{task_id}/cancel", response_model=TaskRead)
def cancel_task(task_id: str, db: DbSession) -> TaskRead:
    task, cancelled = task_service.cancel_pending_task(db, task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Task not found",
        )
    if not cancelled:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Task cannot be cancelled in its current state",
        )

    logger.info(
        "Task cancelled.",
        extra={"event": "task.cancelled", "task_id": task_id},
    )
    try:
        remove_task_from_queues(task_id)
    except RedisError as exc:
        logger.warning(
            "Task %s was cancelled in the database but Redis cleanup failed; "
            "workers will skip any stale queue entries.",
            task_id,
            exc_info=exc,
        )

    return task
