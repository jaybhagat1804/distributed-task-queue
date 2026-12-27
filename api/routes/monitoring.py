from fastapi import APIRouter, Request

from api.schemas import MonitoringStatsResponse
from common.monitoring import QueueMonitor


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