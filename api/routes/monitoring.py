from fastapi import APIRouter, Query, Request

from api.schemas import (
    MonitoringStatsResponse,
    WorkerMonitoringResponse,
    RecentJobResponse,
)
from common.monitoring import (
    QueueMonitor,
    WorkerMonitor,
)
from common.worker_registry import WorkerRegistry


router = APIRouter(
    prefix="/monitoring",
    tags=["Monitoring"],
)


@router.get(
    "/stats",
    response_model=MonitoringStatsResponse,
)
def get_monitoring_stats(
    request: Request,
) -> MonitoringStatsResponse:

    """Return job statistics and current queue depths."""

    monitor = QueueMonitor(
        client=request.app.state.redis,
        queue=request.app.state.queue,
    )

    snapshot = monitor.get_snapshot()

    return MonitoringStatsResponse.model_validate(
        snapshot
    )


@router.get(
    "/workers",
    response_model=WorkerMonitoringResponse,
)
def get_monitoring_workers(
    request: Request,
) -> WorkerMonitoringResponse:

    """Return worker availability and assigned jobs."""

    redis_client = request.app.state.redis

    settings = request.app.state.settings

    worker_registry = WorkerRegistry(
        client=redis_client,
        ttl_seconds=settings.heartbeat_ttl_seconds,
    )

    monitor = WorkerMonitor(
        client=redis_client,
        worker_registry=worker_registry,
    )

    snapshot = monitor.get_snapshot()

    return WorkerMonitoringResponse.model_validate(
        snapshot
    )


@router.get(
    "/jobs",
    response_model=list[RecentJobResponse],
)
def get_recent_jobs(
    request: Request,
    limit: int = Query(
        default=20,
        ge=1,
        le=100,
    ),
) -> list[RecentJobResponse]:

    """Return recent jobs without payloads or results."""

    queue = request.app.state.queue

    jobs = queue.list_jobs(
        status=None
    )

    recent_jobs = jobs[:limit]

    return [
        RecentJobResponse.model_validate(job)
        for job in recent_jobs
    ]