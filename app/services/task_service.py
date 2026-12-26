import hashlib
import json
from dataclasses import dataclass
from uuid import uuid4

from sqlalchemy import func, select, update
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import IdempotencyRecord, Task
from app.schemas import TaskCreate


@dataclass(frozen=True)
class IdempotentTaskResult:
    task: Task | None
    created: bool
    payload_matches: bool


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
        db.commit()
    except Exception:
        db.rollback()
        raise

    db.refresh(task)
    return IdempotentTaskResult(task, True, True)


def create_task(db: Session, task_data: TaskCreate) -> Task:
    task = Task(**task_data.model_dump())
    db.add(task)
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
