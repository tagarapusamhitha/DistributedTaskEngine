import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from redis.exceptions import RedisError
from sqlalchemy.orm import Session

from app.database import get_db
from app.scheduler import enqueue_due_task
from app.schemas import DeadLetterTaskRead, TaskRead
from app.services import task_service


router = APIRouter()
DbSession = Annotated[Session, Depends(get_db)]
logger = logging.getLogger(__name__)


@router.get("", response_model=list[DeadLetterTaskRead])
def list_dead_letter_tasks(db: DbSession) -> list[DeadLetterTaskRead]:
    return task_service.list_dead_letter_tasks(db)


@router.get("/{task_id}", response_model=DeadLetterTaskRead)
def read_dead_letter_task(
    task_id: str,
    db: DbSession,
) -> DeadLetterTaskRead:
    dead_letter_task = task_service.get_dead_letter_task(db, task_id)
    if dead_letter_task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Dead-letter task not found",
        )
    return dead_letter_task


@router.post(
    "/{task_id}/retry",
    response_model=TaskRead,
    status_code=status.HTTP_202_ACCEPTED,
)
def retry_dead_letter_task(task_id: str, db: DbSession) -> TaskRead:
    result = task_service.retry_dead_letter_task(db, task_id)
    if result.state == "not_found":
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Dead-letter task not found",
        )
    if result.state == "task_missing":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="The original task was deleted and cannot be retried",
        )
    if result.state == "already_resolved":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Dead-letter task has already been retried",
        )
    if result.state == "not_retryable":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="The task is not in a retryable failed state",
        )
    if result.task is None:
        raise RuntimeError("Retried task was not available after commit")

    try:
        enqueue_due_task(task_id, db=db)
    except RedisError as exc:
        logger.warning(
            "Dead-letter task %s was reset to pending but could not be "
            "queued; the scheduler will recover it from the database.",
            task_id,
            exc_info=exc,
        )

    logger.info(
        "Dead-letter task was manually retried.",
        extra={
            "event": "dlq.redriven",
            "task_id": task_id,
            "priority": result.task.priority,
        },
    )
    return result.task
