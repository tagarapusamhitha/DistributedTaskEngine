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


class BasicHealthResponse(BaseModel):
    status: Literal["ok"]
    checked_at: datetime


class LivenessResponse(BaseModel):
    status: Literal["alive"]


class ReadinessResponse(BaseModel):
    status: Literal["ready", "not_ready"]
    database_status: Literal["available", "unavailable"]
    redis_status: Literal["available", "unavailable"]
    checked_at: datetime


class TaskCountsResponse(BaseModel):
    total_created: int
    retained_total: int
    pending: int
    in_progress: int
    completed: int
    failed: int
    cancelled: int


class ExecutionMetricsResponse(BaseModel):
    total_successful_executions: int
    total_failed_executions: int
    average_execution_duration_ms: float | None
    maximum_execution_duration_ms: float | None
    task_success_rate: float
    task_failure_rate: float


class FailureCategoryCount(BaseModel):
    category: str
    count: int


class RetryMetricsResponse(BaseModel):
    total_retry_attempts: int
    tasks_awaiting_retries: int
    retry_exhaustion_count: int
    active_dlq_records: int
    resolved_dlq_records: int
    manual_dlq_redrive_count: int
    most_recent_failure_at: datetime | None
    common_failure_categories: list[FailureCategoryCount]


class MonitoringMetricsResponse(BaseModel):
    generated_at: datetime
    tasks: TaskCountsResponse
    executions: ExecutionMetricsResponse
    retries: RetryMetricsResponse


class WorkerCountsResponse(BaseModel):
    total: int
    active: int
    idle: int
    offline: int


class WorkerMonitoringItem(BaseModel):
    worker_id: str
    host_name: str
    process_id: int
    worker_version: str | None
    status: Literal["active", "idle", "offline"]
    started_at: datetime
    last_heartbeat_at: datetime
    heartbeat_age_seconds: float
    current_task_id: str | None
    completed_task_count: int
    failed_task_count: int
    total_processed_task_count: int


class WorkerMonitoringResponse(BaseModel):
    generated_at: datetime
    offline_timeout_seconds: float
    counts: WorkerCountsResponse
    workers: list[WorkerMonitoringItem]
    truncated: bool


class QueueDepthsResponse(BaseModel):
    high: int | None
    medium: int | None
    low: int | None


class QueueMonitoringResponse(BaseModel):
    status: Literal["healthy", "degraded"]
    redis_status: Literal["available", "unavailable"]
    database_status: Literal["available", "unavailable"]
    depths: QueueDepthsResponse
    total_queued_tasks: int | None
    scheduled_pending_tasks: int | None
    checked_at: datetime
    last_successful_queue_check: datetime | None
    inspection_error: str | None


class MonitoringOverviewResponse(BaseModel):
    generated_at: datetime
    application_status: Literal["healthy", "degraded"]
    database_status: Literal["available", "unavailable"]
    redis_status: Literal["available", "unavailable"]
    workers: WorkerCountsResponse | None
    tasks: TaskCountsResponse | None
    executions: ExecutionMetricsResponse | None
    retries: RetryMetricsResponse | None
    queues: QueueMonitoringResponse


class RecentFailureResponse(BaseModel):
    task_id: str
    worker_id: str
    outcome: Literal["failed", "interrupted"]
    execution_at: datetime
    duration_ms: float | None
    retry_attempt: bool
    error_category: str | None
    current_task_status: TaskStatus | None
    priority: TaskPriority | None
    retry_count: int | None
    max_retries: int | None


class FailureMonitoringResponse(BaseModel):
    generated_at: datetime
    retries: RetryMetricsResponse
    recent_failures: list[RecentFailureResponse]
    truncated: bool