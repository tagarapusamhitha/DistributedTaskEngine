import hashlib
import json
from dataclasses import dataclass
from typing import Literal
from uuid import uuid4

from sqlalchemy import func, insert, select, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import (
    DeadLetterTask,
    IdempotencyRecord,
    Task,
    TaskCreationEvent,
)
from app.schemas import TaskCreate


@dataclass(frozen=True)
class IdempotentTaskResult:
    task: Task | None
    created: bool
    payload_matches: bool


@dataclass(frozen=True)
class DeadLetterRetryResult:
    task: Task | None
    state: Literal[
        "retried",
        "not_found",
        "task_missing",
        "already_resolved",
        "not_retryable",
    ]


def task_payload_hash(task_data: TaskCreate) -> str:
    canonical_payload = json.dumps(
        task_data.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical_payload.encode("utf-8")).hexdigest()


def _existing_idempotent_task(
    db: Session,
    idempotency_key: str,
    payload_hash: str,
) -> IdempotentTaskResult:
    record = db.get(IdempotencyRecord, idempotency_key)
    if record is None:
        raise RuntimeError(
            "Idempotency key conflict occurred without a persisted record"
        )
    if record.payload_hash != payload_hash:
        return IdempotentTaskResult(None, False, False)

    return IdempotentTaskResult(
        db.get(Task, record.task_id),
        False,
        True,
    )


def create_task_idempotently(
    db: Session,
    task_data: TaskCreate,
    idempotency_key: str,
    payload_hash: str,
) -> IdempotentTaskResult:
    task_id = str(uuid4())
    record_insert = sqlite_insert(IdempotencyRecord).values(
        idempotency_key=idempotency_key,
        payload_hash=payload_hash,
        task_id=task_id,
    )

    try:
        insert_result = db.execute(
            record_insert.on_conflict_do_nothing(
                index_elements=[IdempotencyRecord.idempotency_key]
            )
        )
    except IntegrityError:
        db.rollback()
        if db.get(IdempotencyRecord, idempotency_key) is None:
            raise
        return _existing_idempotent_task(db, idempotency_key, payload_hash)

    if insert_result.rowcount != 1:
        db.rollback()
        return _existing_idempotent_task(db, idempotency_key, payload_hash)

    task = Task(task_id=task_id, **task_data.model_dump())
    db.add(task)
    try:
        db.flush()
        db.execute(
            insert(TaskCreationEvent).values(
                task_id=task.task_id,
                created_at=task.created_at,
            )
        )
        db.commit()
    except Exception:
        db.rollback()
        raise

    db.refresh(task)
    return IdempotentTaskResult(task, True, True)


def create_task(db: Session, task_data: TaskCreate) -> Task:
    task = Task(**task_data.model_dump())
    db.add(task)
    db.flush()
    db.execute(
        insert(TaskCreationEvent).values(
            task_id=task.task_id,
            created_at=task.created_at,
        )
    )
    db.commit()
    db.refresh(task)
    return task


def list_tasks(db: Session) -> list[Task]:
    statement = select(Task).order_by(Task.created_at.desc(), Task.task_id)
    return list(db.scalars(statement).all())


def get_task(db: Session, task_id: str) -> Task | None:
    return db.get(Task, task_id)


def delete_task(db: Session, task_id: str) -> bool:
    task = db.get(Task, task_id)
    if task is None:
        return False

    db.delete(task)
    db.commit()
    return True


def cancel_pending_task(db: Session, task_id: str) -> tuple[Task | None, bool]:
    result = db.execute(
        update(Task)
        .where(Task.task_id == task_id, Task.status == "pending")
        .values(
            status="cancelled",
            enqueued_at=None,
            updated_at=func.current_timestamp(),
        )
    )
    db.commit()

    cancelled = result.rowcount == 1
    db.expire_all()
    return db.get(Task, task_id), cancelled


def list_dead_letter_tasks(db: Session) -> list[DeadLetterTask]:
    statement = select(DeadLetterTask).order_by(
        DeadLetterTask.failed_at.desc(),
        DeadLetterTask.task_id,
    )
    return list(db.scalars(statement).all())


def get_dead_letter_task(
    db: Session,
    task_id: str,
) -> DeadLetterTask | None:
    return db.get(DeadLetterTask, task_id)


def _dead_letter_retry_result(
    db: Session,
    task_id: str,
) -> DeadLetterRetryResult:
    db.expire_all()
    dead_letter_task = db.get(DeadLetterTask, task_id)
    if dead_letter_task is None:
        return DeadLetterRetryResult(None, "not_found")

    task = db.get(Task, task_id)
    if task is None:
        return DeadLetterRetryResult(None, "task_missing")
    if dead_letter_task.resolved_at is not None:
        return DeadLetterRetryResult(task, "already_resolved")
    return DeadLetterRetryResult(task, "not_retryable")


def retry_dead_letter_task(
    db: Session,
    task_id: str,
) -> DeadLetterRetryResult:
    active_dead_letter_task = select(DeadLetterTask.task_id).where(
        DeadLetterTask.task_id == task_id,
        DeadLetterTask.resolved_at.is_(None),
    )
    task_update = db.execute(
        update(Task)
        .where(
            Task.task_id == task_id,
            Task.status == "failed",
            Task.task_id.in_(active_dead_letter_task),
        )
        .values(
            status="pending",
            retry_count=0,
            last_error=None,
            enqueued_at=None,
            updated_at=func.current_timestamp(),
        )
    )
    if task_update.rowcount != 1:
        db.rollback()
        return _dead_letter_retry_result(db, task_id)

    dlq_update = db.execute(
        update(DeadLetterTask)
        .where(
            DeadLetterTask.task_id == task_id,
            DeadLetterTask.resolved_at.is_(None),
        )
        .values(
            resolved_at=func.current_timestamp(),
            redrive_count=DeadLetterTask.redrive_count + 1,
        )
    )
    if dlq_update.rowcount != 1:
        db.rollback()
        return _dead_letter_retry_result(db, task_id)

    try:
        db.commit()
    except Exception:
        db.rollback()
        raise

    db.expire_all()
    return DeadLetterRetryResult(db.get(Task, task_id), "retried")
