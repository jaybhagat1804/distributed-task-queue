import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from common.constants import JobStatus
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

@router.get(
    "/{job_id}",
    response_model=JobResponse,
    status_code=status.HTTP_200_OK,
    summary="Retrieve a job by its ID",
)
def get_job(
    job_id: UUID,
    queue: Annotated[TaskQueue, Depends(get_queue)],
) -> JobResponse:

    try:

        job = queue.get_job(job_id)

    except (ConnectionError, TimeoutError) as exc:

        logger.exception("Redis unavailable during job retrieval.")

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Queue is temporarily unavailable.",
        ) from exc

    except (QueueDataError, RedisError) as exc:

        logger.exception("Queue error during job retrieval.")

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unable to retrieve job.",
        ) from exc

    if job is None:

        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job with ID {job_id} not found.",
        )

    return JobResponse.model_validate(job)
@router.get(
    "",
    response_model=list[JobResponse],
    status_code=status.HTTP_200_OK,
    summary="Retrieve and filter jobs",
)
def list_jobs(
    queue: Annotated[TaskQueue, Depends(get_queue)],
    job_status: Annotated[
        JobStatus | None,
        Query(
            alias="status",
            description="Filter jobs by their current status.",
        ),
    ] = None,
) -> list[JobResponse]:

    try:

        jobs = queue.list_jobs(status=job_status)

    except (ConnectionError, TimeoutError) as exc:

        logger.exception("Redis unavailable during job listing.")

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Queue is temporarily unavailable.",
        ) from exc

    except (QueueDataError, RedisError) as exc:

        logger.exception("Queue error during job listing.")

        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Unable to retrieve jobs.",
        ) from exc

    return [
        JobResponse.model_validate(job)
        for job in jobs
    ]