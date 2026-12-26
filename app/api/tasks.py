
import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Response, status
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


@router.post("", response_model=TaskRead, status_code=status.HTTP_201_CREATED)
def create_task(task: TaskCreate, db: DbSession) -> TaskRead:
    created_task = task_service.create_task(db, task)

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
