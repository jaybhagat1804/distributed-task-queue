from pathlib import Path

from fastapi.staticfiles import StaticFiles

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, status
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from common.config import get_settings
from common.redis_client import create_redis_client
from common.queue import TaskQueue

from api.routes.jobs import router as jobs_router
from api.routes.stats import router as stats_router

from api.exceptions import register_exception_handlers
from api.routes.dlq import router as dlq_router
from api.routes.monitoring import router as monitoring_router
from api.security import SecurityMiddleware

DASHBOARD_DIR = (
    Path(__file__).resolve().parents[1]
    / "dashboard"
)

logger = logging.getLogger("uvicorn.error")


@asynccontextmanager
async def lifespan(app: FastAPI):

    # Application startup
    settings = get_settings()
    redis_client = create_redis_client(settings)

    try:
        # Verify Redis connectivity
        await run_in_threadpool(redis_client.ping)

        # Initialize application-level resources
        app.state.settings = settings
        app.state.redis = redis_client
        app.state.queue = TaskQueue(redis_client)

        logger.info("Redis connection established successfully.")
        logger.info("Task queue initialized successfully.")

        yield

    finally:
        # Application shutdown
        await run_in_threadpool(redis_client.close)

        logger.info("Redis connection closed.")


app = FastAPI(
    title="Distributed Task Queue",
    description="REST API for managing distributed background tasks.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    SecurityMiddleware
)

register_exception_handlers(app)

app.include_router(jobs_router)
app.include_router(stats_router)
app.include_router(dlq_router)
app.include_router(monitoring_router)

@app.get("/health", tags=["Health"])
def health_check() -> dict[str, str]:

    return {
        "status": "healthy"
    }


@app.get("/ready", tags=["Health"])
def readiness_check(request: Request) -> dict[str, str]:

    try:
        request.app.state.redis.ping()

    except RedisError as exc:

        logger.warning("Redis readiness check failed.")

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Redis is unavailable."
        ) from exc

    return {
        "status": "ready",
        "redis": "connected"
    }

app.mount(
    "/dashboard",
    StaticFiles(
        directory=str(DASHBOARD_DIR),
        html=True,
    ),
    name="dashboard",
)