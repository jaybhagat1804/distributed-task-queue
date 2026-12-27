from dataclasses import dataclass
from uuid import UUID

from redis import Redis
from redis.exceptions import ResponseError

from common.constants import (
    JOBS_INDEX_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    REGISTERED_WORKERS_KEY,
    JobStatus,
    job_key,
    worker_heartbeat_key,
)

from common.models import utc_now

from common.queue import (
    TaskQueue,
    QueueDataError,
)

from common.worker_registry import WorkerRegistry
from common.delayed_queue import DelayedRetryQueue


_RECOVERY_ERROR = (
    "Worker heartbeat expired before job completion."
)

_REMOVE_DEAD_WORKER_SCRIPT = """
local registered_workers = KEYS[1]
local heartbeat_key = KEYS[2]

local worker_id = ARGV[1]

-- Verify that the worker is still registered.

if redis.call(
    'SISMEMBER',
    registered_workers,
    worker_id
) ~= 1 then
    return 0
end

-- Never remove a worker with an active heartbeat.

if redis.call(
    'EXISTS',
    heartbeat_key
) == 1 then
    return 0
end

return redis.call(
    'SREM',
    registered_workers,
    worker_id
)
"""

@dataclass(frozen=True, slots=True)
class RecoveryResult:

    requeued: int = 0

    failed: int = 0

    registration_removed: bool = False

class JobRecovery:

    def __init__(
        self,
        client: Redis,
        worker_registry: WorkerRegistry,
        delayed_queue: DelayedRetryQueue | None = None,
    ) -> None:

        self._client = client

        self._worker_registry = worker_registry

        self._delayed_queue = (
            delayed_queue
            if delayed_queue is not None
            else DelayedRetryQueue(
                client=client,
                retry_policy=None,
            )
        )

        self._queue = TaskQueue(client)

        self._remove_worker_script = (
            client.register_script(
                _REMOVE_DEAD_WORKER_SCRIPT
            )
        )

    def recover_worker(
        self,
        worker_id: UUID | str,
    ) -> RecoveryResult:

        worker_id = UUID(str(worker_id))

        worker_id_str = str(worker_id)

        if not self._worker_registry.is_registered_and_dead(
            worker_id
        ):

            return RecoveryResult()

        processing_job_ids = self._client.lrange(
            PROCESSING_QUEUE_KEY,
            0,
            -1,
        )

        requeued = 0

        failed = 0

        for job_id in processing_job_ids:

            job = self._queue.get_job(job_id)

            if job is None:

                raise QueueDataError(
                    f"Processing queue references "
                    f"missing job {job_id}."
                )

            if job.status != JobStatus.RUNNING:

                continue

            if job.worker_id != worker_id:

                continue

            if job.claim_token is None:

                raise QueueDataError(
                    f"Running job {job_id} "
                    "has no claim token."
                )

            # Shared atomic failure and DLQ transition.

            record = self._delayed_queue.transition_failure(
                job_id=job.id,
                worker_id=worker_id,
                claim_token=job.claim_token,
                error=_RECOVERY_ERROR,
                expired_worker=True,
            )

            if record is None:

                continue

            if record["status"] == JobStatus.PENDING:

                requeued += 1

            elif record["status"] == JobStatus.FAILED:

                failed += 1

            else:

                raise QueueDataError(
                    "Unexpected job status "
                    "after recovery."
                )

        # Remove the worker registration only after
        # successfully processing its orphaned jobs.

        removed = self._remove_worker_script(
            keys=[
                REGISTERED_WORKERS_KEY,
                worker_heartbeat_key(worker_id),
            ],
            args=[
                worker_id_str,
            ],
        )

        return RecoveryResult(
            requeued=requeued,
            failed=failed,
            registration_removed=bool(removed),
        )