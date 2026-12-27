from secrets import compare_digest
from uuid import UUID

from fastapi import (
    APIRouter,
    Depends,
    Header,
    HTTPException,
    Request,
    status,
)

from api.schemas import (
    DeadLetterJobResponse,
    RedriveResponse,
)

from common.dead_letter_queue import (
    DeadLetterQueue,
    RedriveNotAllowedError,
)

from common.queue import JobNotFoundError


def require_dlq_admin(
    request: Request,
    admin_token: str | None = Header(
        default=None,
        alias="X-DTQ-Admin-Token",
    ),
) -> None:

    configured_token = (
        request.app.state.settings.dlq_admin_token
    )

    if (
        configured_token is None
        or not configured_token.get_secret_value()
    ):

        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="DLQ administration is disabled.",
        )

    expected_token = (
        configured_token.get_secret_value()
    )

    if (
        admin_token is None

        or not compare_digest(
            admin_token.encode("utf-8"),
            expected_token.encode("utf-8"),
        )
    ):

        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid administrator token.",
        )


router = APIRouter(
    prefix="/dlq",
    tags=["Dead-letter queue"],
    dependencies=[
        Depends(require_dlq_admin)
    ],
)


@router.get(
    "",
    response_model=list[DeadLetterJobResponse],
)
def list_dead_letter_jobs(
    request: Request,
):

    dlq = DeadLetterQueue(
        request.app.state.redis
    )

    return dlq.list_jobs()


@router.get(
    "/{job_id}",
    response_model=DeadLetterJobResponse,
)
def get_dead_letter_job(
    job_id: UUID,
    request: Request,
):

    dlq = DeadLetterQueue(
        request.app.state.redis
    )

    job = dlq.get_job(job_id)

    if job is None:

        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Dead-letter job not found.",
        )

    return job


@router.post(
    "/{job_id}/redrive",
    response_model=RedriveResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def redrive_job(
    job_id: UUID,
    request: Request,
):

    dlq = DeadLetterQueue(
        request.app.state.redis
    )

    try:

        new_job_id = dlq.redrive(
            job_id
        )

    except JobNotFoundError as exc:

        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found.",
        ) from exc

    except RedriveNotAllowedError as exc:

        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    return RedriveResponse(
        source_job_id=job_id,
        job_id=new_job_id,
    )