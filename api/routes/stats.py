import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from redis.exceptions import (
    ConnectionError,
    TimeoutError,
    RedisError,
)

from api.dependencies import get_queue
from api.schemas import QueueStatsResponse

from common.queue import TaskQueue, QueueDataError


logger = logging.getLogger(__name__)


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

    try:

        stats = queue.get_stats()

    except (ConnectionError, TimeoutError) as exc:

        logger.exception("Redis unavailable during statistics retrieval.")

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Queue is temporarily unavailable.",
        ) from exc

    except (QueueDataError, RedisError) as exc:

        logger.exception("Queue error during statistics retrieval.")

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unable to retrieve queue statistics.",
        ) from exc

    normalized_stats = {
        key.lower(): value
        for key, value in stats.items()
    }

    return QueueStatsResponse.model_validate(normalized_stats)