
from enum import StrEnum
from typing import Final
from uuid import UUID


# Application namespace
KEY_PREFIX: Final[str] = "dtq"


# Static Redis keys
PENDING_QUEUE_KEY: Final[str] = (
    f"{KEY_PREFIX}:queue:pending"
)

PROCESSING_QUEUE_KEY: Final[str] = (
    f"{KEY_PREFIX}:queue:processing"
)

DELAYED_QUEUE_KEY: Final[str] = f"{KEY_PREFIX}:queue:delayed"

DEAD_LETTER_QUEUE_KEY: Final[str] = (
    f"{KEY_PREFIX}:queue:dead-letter"
)

REDRIVEN_JOBS_KEY: Final[str] = (
    f"{KEY_PREFIX}:dlq:redriven"
)

JOBS_INDEX_KEY: Final[str] = (
    f"{KEY_PREFIX}:jobs:index"
)

REGISTERED_WORKERS_KEY: Final[str] = (
    f"{KEY_PREFIX}:workers:registered"
)


# Job lifecycle states
class JobStatus(StrEnum):

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"


# Dynamic Redis key generators
def job_key(job_id: UUID | str) -> str:

    """Generate the Redis key for a particular job."""

    return f"{KEY_PREFIX}:job:{UUID(str(job_id))}"


def worker_heartbeat_key(worker_id: UUID | str) -> str:

    """Generate the heartbeat key for a particular worker."""

    return (
        f"{KEY_PREFIX}:worker:"
        f"{UUID(str(worker_id))}:heartbeat"
    )
