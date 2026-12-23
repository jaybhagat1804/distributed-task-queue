from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status

from api.dependencies import get_queue, get_app_settings
from api.schemas import JobCreateRequest, JobResponse

from common.config import Settings
from common.constants import JobStatus
from common.models import Job
from common.queue import TaskQueue


router = APIRouter(
    prefix="/jobs",
    tags=["Jobs"],
)


# --------------------------------------------------
# POST /jobs
# --------------------------------------------------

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

    job = Job(
        type=payload.type,
        data=payload.data,
        max_attempts=settings.max_attempts,
    )

    enqueued_job = queue.enqueue(job)

    return JobResponse.model_validate(enqueued_job)


# --------------------------------------------------
# GET /jobs/{job_id}
# --------------------------------------------------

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

    job = queue.get_job(job_id)

    if job is None:

        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job with ID {job_id} not found.",
        )

    return JobResponse.model_validate(job)


# --------------------------------------------------
# GET /jobs
# --------------------------------------------------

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

    jobs = queue.list_jobs(status=job_status)

    return [
        JobResponse.model_validate(job)
        for job in jobs
    ]