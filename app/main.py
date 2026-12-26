from contextlib import asynccontextmanager
from collections.abc import AsyncGenerator

from fastapi import FastAPI

from app.api.tasks import router as tasks_router
from app.database import engine, migrate_database
from app.models import Task


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    Task.metadata.create_all(bind=engine)
    migrate_database(engine)
    yield


app = FastAPI(title="DistributedTaskEngine", lifespan=lifespan)
app.include_router(tasks_router, prefix="/tasks", tags=["tasks"])
