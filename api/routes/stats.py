from typing import Annotated

from fastapi import APIRouter, Depends, status

from api.dependencies import get_queue
from api.schemas import QueueStatsResponse

from common.queue import TaskQueue


router = APIRouter(
    prefix="/stats",
    tags=["Statistics"],
)


@router.get(
    "",
    response_model=QueueStatsResponse,
    status_code=status.HTTP_200_OK,
    summary="Retrieve queue statistics",
)
def get_stats(
    queue: Annotated[TaskQueue, Depends(get_queue)],
) -> QueueStatsResponse:

    stats = queue.get_stats()

    normalized_stats = {
        key.lower(): value
        for key, value in stats.items()
    }

    return QueueStatsResponse.model_validate(normalized_stats)