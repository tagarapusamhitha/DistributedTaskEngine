import logging
from datetime import datetime, timezone
from typing import Annotated, Callable, TypeVar

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas import (
    BasicHealthResponse,
    FailureMonitoringResponse,
    LivenessResponse,
    MonitoringMetricsResponse,
    MonitoringOverviewResponse,
    QueueMonitoringResponse,
    ReadinessResponse,
    WorkerMonitoringResponse,
)
from app.services import monitoring_service


health_router = APIRouter()
monitoring_router = APIRouter()
DbSession = Annotated[Session, Depends(get_db)]
logger = logging.getLogger(__name__)
ResultT = TypeVar("ResultT")


def _read_database(
    db: Session,
    operation: Callable[[], ResultT],
) -> ResultT:
    if not monitoring_service.check_database(db):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database is unavailable",
        )
    try:
        return operation()
    except SQLAlchemyError as exc:
        logger.exception(
            "Monitoring query failed because the database is unavailable.",
            exc_info=exc,
            extra={"event": "monitoring.database_query_failed"},
        )
        monitoring_service.rollback_database_session(db)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database is unavailable",
        ) from exc


@health_router.get("", response_model=BasicHealthResponse)
def health() -> BasicHealthResponse:
    return BasicHealthResponse(
        status="ok",
        checked_at=datetime.now(timezone.utc),
    )


@health_router.get("/live", response_model=LivenessResponse)
def liveness() -> LivenessResponse:
    return LivenessResponse(status="alive")


@health_router.get("/ready", response_model=ReadinessResponse)
def readiness(
    response: Response,
    db: DbSession,
) -> ReadinessResponse:
    database_available = monitoring_service.check_database(db)
    redis_available = monitoring_service.check_redis()
    ready = database_available and redis_available
    response.status_code = (
        status.HTTP_200_OK if ready else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return ReadinessResponse(
        status="ready" if ready else "not_ready",
        database_status="available" if database_available else "unavailable",
        redis_status="available" if redis_available else "unavailable",
        checked_at=datetime.now(timezone.utc),
    )


@monitoring_router.get(
    "/overview",
    response_model=MonitoringOverviewResponse,
)
def overview(db: DbSession) -> MonitoringOverviewResponse:
    database_available = monitoring_service.check_database(db)
    tasks = None
    executions = None
    retries = None
    workers = None

    if database_available:
        try:
            metrics = monitoring_service.load_metrics(db)
            worker_data = monitoring_service.load_workers(db)
            tasks = metrics["tasks"]
            executions = metrics["executions"]
            retries = metrics["retries"]
            workers = worker_data["counts"]
        except SQLAlchemyError as exc:
            logger.exception(
                "Could not load the monitoring overview from the database.",
                exc_info=exc,
                extra={"event": "monitoring.overview_database_failed"},
            )
            monitoring_service.rollback_database_session(db)
            database_available = False

    queue_data = monitoring_service.inspect_redis_queues()
    scheduled_pending = None
    if database_available:
        try:
            scheduled_pending = monitoring_service.load_scheduled_pending_count(db)
        except SQLAlchemyError as exc:
            logger.exception(
                "Could not count scheduled tasks.",
                exc_info=exc,
                extra={"event": "monitoring.scheduled_count_failed"},
            )
            monitoring_service.rollback_database_session(db)
            database_available = False
            tasks = None
            executions = None
            retries = None
            workers = None

    queue_data["database_status"] = (
        "available" if database_available else "unavailable"
    )
    queue_data["scheduled_pending_tasks"] = scheduled_pending
    application_healthy = (
        database_available and queue_data["redis_status"] == "available"
    )
    return MonitoringOverviewResponse(
        generated_at=datetime.now(timezone.utc),
        application_status="healthy" if application_healthy else "degraded",
        database_status=(
            "available" if database_available else "unavailable"
        ),
        redis_status=queue_data["redis_status"],
        workers=workers,
        tasks=tasks,
        executions=executions,
        retries=retries,
        queues=QueueMonitoringResponse(**queue_data),
    )


@monitoring_router.get(
    "/workers",
    response_model=WorkerMonitoringResponse,
)
def workers(db: DbSession) -> WorkerMonitoringResponse:
    return WorkerMonitoringResponse(
        **_read_database(db, lambda: monitoring_service.load_workers(db))
    )


@monitoring_router.get(
    "/metrics",
    response_model=MonitoringMetricsResponse,
)
def metrics(db: DbSession) -> MonitoringMetricsResponse:
    return MonitoringMetricsResponse(
        **_read_database(db, lambda: monitoring_service.load_metrics(db))
    )


@monitoring_router.get(
    "/queues",
    response_model=QueueMonitoringResponse,
)
def queues(db: DbSession) -> QueueMonitoringResponse:
    database_available = monitoring_service.check_database(db)
    scheduled_pending = None
    if database_available:
        try:
            scheduled_pending = monitoring_service.load_scheduled_pending_count(db)
        except SQLAlchemyError as exc:
            logger.exception(
                "Could not count scheduled tasks for queue monitoring.",
                exc_info=exc,
                extra={"event": "monitoring.scheduled_count_failed"},
            )
            monitoring_service.rollback_database_session(db)
            database_available = False

    queue_data = monitoring_service.inspect_redis_queues()
    queue_data["database_status"] = (
        "available" if database_available else "unavailable"
    )
    queue_data["scheduled_pending_tasks"] = scheduled_pending
    return QueueMonitoringResponse(**queue_data)


@monitoring_router.get(
    "/failures",
    response_model=FailureMonitoringResponse,
)
def failures(db: DbSession) -> FailureMonitoringResponse:
    return FailureMonitoringResponse(
        **_read_database(db, lambda: monitoring_service.load_recent_failures(db))
    )
