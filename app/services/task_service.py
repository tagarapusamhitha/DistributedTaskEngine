from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.models import Task
from app.schemas import TaskCreate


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
