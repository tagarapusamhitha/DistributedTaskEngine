from contextlib import asynccontextmanager
from collections.abc import AsyncGenerator
import logging

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.api.dead_letter import router as dead_letter_router
from app.api.monitoring import health_router, monitoring_router
from app.api.tasks import router as tasks_router
from app.database import engine, migrate_database
from app.logging_config import configure_logging
from app.models import Task


configure_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    Task.metadata.create_all(bind=engine)
    migrate_database(engine)
    yield


app = FastAPI(title="DistributedTaskEngine", lifespan=lifespan)
app.include_router(tasks_router, prefix="/tasks", tags=["tasks"])
app.include_router(
    dead_letter_router,
    prefix="/dead-letter-tasks",
    tags=["dead-letter-tasks"],
)
app.include_router(health_router, prefix="/health", tags=["health"])
app.include_router(
    monitoring_router,
    prefix="/monitoring",
    tags=["monitoring"],
)


@app.exception_handler(SQLAlchemyError)
async def handle_database_error(_, exc: SQLAlchemyError) -> JSONResponse:
    logger.exception(
        "Database request failed.",
        exc_info=exc,
        extra={"event": "database.request_failed"},
    )
    return JSONResponse(
        status_code=500,
        content={"detail": "Database operation failed"},
    )
