from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


TaskStatus = Literal["pending", "in_progress", "completed", "failed", "cancelled"]
TaskPriority = Literal["low", "medium", "high"]


class TaskCreate(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=2000)
    status: TaskStatus = "pending"
    priority: TaskPriority = "medium"
    scheduled_at: datetime | None = None

    @field_validator("name", mode="before")
    @classmethod
    def strip_name(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value

    @field_validator("scheduled_at")
    @classmethod
    def normalize_scheduled_at(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scheduled_at must include a timezone")
        return value.astimezone(timezone.utc)


class TaskRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    task_id: str
    name: str
    description: str | None
    status: TaskStatus
    priority: TaskPriority

    # Phase 4: Retry information
    retry_count: int
    max_retries: int
    last_error: str | None
    scheduled_at: datetime | None

    created_at: datetime
    updated_at: datetime

    @field_validator("scheduled_at", mode="before")
    @classmethod
    def attach_utc_to_stored_datetime(
        cls,
        value: datetime | None,
    ) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


class DeadLetterTaskRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    task_id: str
    name: str
    description: str | None
    priority: TaskPriority
    scheduled_at: datetime | None
    original_created_at: datetime
    max_retries: int
    retry_count: int
    last_error: str
    first_failed_at: datetime
    failed_at: datetime
    failure_count: int
    resolved_at: datetime | None

    @field_validator(
        "scheduled_at",
        "original_created_at",
        "first_failed_at",
        "failed_at",
        "resolved_at",
        mode="before",
    )
    @classmethod
    def attach_utc_to_stored_datetime(
        cls,
        value: datetime | None,
    ) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)