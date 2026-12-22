import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from redis.exceptions import (
    ConnectionError,
    TimeoutError,
    RedisError,
)

from api.dependencies import get_queue, get_app_settings
from api.schemas import JobCreateRequest, JobResponse

from common.config import Settings
from common.models import Job
from common.queue import (
    TaskQueue,
    JobAlreadyExistsError,
    QueueDataError,
)


logger = logging.getLogger(__name__)


router = APIRouter(
    prefix="/jobs",
    tags=["Jobs"],
)


@router.post(
    "",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a new job",
)
def create_job(
    payload: JobCreateRequest,
    queue: Annotated[TaskQueue, Depends(get_queue)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> JobResponse:

    # Create a new job
    job = Job(
        type=payload.type,
        data=payload.data,
        max_attempts=settings.max_attempts,
    )

    try:

        # Submit the job to Redis
        enqueued_job = queue.enqueue(job)

    except JobAlreadyExistsError as exc:

        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Job already exists.",
        ) from exc

    except (ConnectionError, TimeoutError) as exc:

        logger.exception("Redis unavailable during job submission.")

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Queue unavailable. Job submission outcome is uncertain.",
        ) from exc

    except (QueueDataError, RedisError) as exc:

        logger.exception("Queue error during job submission.")

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unable to submit job.",
        ) from exc

    return JobResponse.model_validate(enqueued_job)