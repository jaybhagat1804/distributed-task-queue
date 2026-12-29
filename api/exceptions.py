import logging

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from redis.exceptions import (
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError,
    RedisError,
)

from common.queue import (
    JobAlreadyExistsError,
    QueueDataError,
)


logger = logging.getLogger(__name__)


# --------------------------------------------------
# 409 Conflict
# --------------------------------------------------

async def job_already_exists_handler(
    request: Request,
    exc: JobAlreadyExistsError,
) -> JSONResponse:

    return JSONResponse(
        status_code=status.HTTP_409_CONFLICT,
        content={
            "detail": "Job already exists."
        },
    )


# --------------------------------------------------
# 422 Request Validation Error
# --------------------------------------------------

async def validation_error_handler(
    request: Request,
    exc: RequestValidationError,
) -> JSONResponse:

    errors = []

    for error in exc.errors():

        errors.append({
            "type": error["type"],
            "loc": list(error["loc"]),
            "msg": error["msg"],
        })

    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        content={
            "detail": errors
        },
    )


# --------------------------------------------------
# 503 Redis Unavailable
# --------------------------------------------------

async def redis_unavailable_handler(
    request: Request,
    exc: RedisConnectionError | RedisTimeoutError,
) -> JSONResponse:

    logger.error(
        "Redis unavailable during %s %s",
        request.method,
        request.url.path,
    )

    if request.method == "POST" and request.url.path == "/jobs":

        detail = (
            "Queue unavailable. "
            "Job submission outcome is uncertain."
        )

    else:

        detail = "Queue is temporarily unavailable."

    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={
            "detail": detail
        },
    )


# --------------------------------------------------
# 500 Queue Data Error / Redis Operation Error
# --------------------------------------------------

async def queue_error_handler(
    request: Request,
    exc: QueueDataError | RedisError,
) -> JSONResponse:

    logger.error(
        "Queue error during %s %s",
        request.method,
        request.url.path,
        exc_info=(type(exc), exc, exc.__traceback__),
    )

    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "detail": "Internal queue error."
        },
    )


# --------------------------------------------------
# 500 Unexpected Internal Server Error
# --------------------------------------------------

async def unexpected_error_handler(
    request: Request,
    exc: Exception,
) -> JSONResponse:

    logger.error(
        "Unexpected error during %s %s",
        request.method,
        request.url.path,
        exc_info=(type(exc), exc, exc.__traceback__),
    )

    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "detail": "Internal server error."
        },
    )


# --------------------------------------------------
# Register Exception Handlers
# --------------------------------------------------

def register_exception_handlers(app: FastAPI) -> None:

    app.add_exception_handler(
        JobAlreadyExistsError,
        job_already_exists_handler,
    )

    app.add_exception_handler(
        RequestValidationError,
        validation_error_handler,
    )

    app.add_exception_handler(
        RedisConnectionError,
        redis_unavailable_handler,
    )

    app.add_exception_handler(
        RedisTimeoutError,
        redis_unavailable_handler,
    )

    app.add_exception_handler(
        QueueDataError,
        queue_error_handler,
    )

    app.add_exception_handler(
        RedisError,
        queue_error_handler,
    )

    app.add_exception_handler(
        Exception,
        unexpected_error_handler,
    )