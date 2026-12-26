from contextlib import asynccontextmanager
from collections.abc import AsyncGenerator
from collections.abc import Awaitable, Callable
import logging

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from sqlalchemy.exc import SQLAlchemyError

from app.api.dead_letter import router as dead_letter_router
from app.api.monitoring import health_router, monitoring_router
from app.api.tasks import router as tasks_router
from app.config import settings
from app.database import engine, upgrade_database
from app.logging_config import configure_logging
from app import queue


configure_logging()
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    if settings.auto_migrate:
        upgrade_database(engine)
    try:
        yield
    finally:
        close_client = getattr(queue.redis_client, "close", None)
        if close_client is not None:
            close_client()


app = FastAPI(
    title="DistributedTaskEngine",
    lifespan=lifespan,
    docs_url="/docs" if settings.api_docs_enabled else None,
    redoc_url="/redoc" if settings.api_docs_enabled else None,
    openapi_url="/openapi.json" if settings.api_docs_enabled else None,
)
if settings.cors_allowed_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_allowed_origins),
        allow_credentials=False,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["Content-Type", "Idempotency-Key"],
    )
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


@app.middleware("http")
async def add_security_headers(
    request: Request,
    call_next: Callable[[Request], Awaitable[Response]],
) -> Response:
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    if request.url.scheme == "https":
        response.headers["Strict-Transport-Security"] = "max-age=31536000"
    return response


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
