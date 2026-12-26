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


_RECOVER_JOB_SCRIPT = """
local job_key = KEYS[1]
local processing_queue = KEYS[2]
local pending_queue = KEYS[3]
local jobs_index = KEYS[4]
local registered_workers = KEYS[5]
local heartbeat_key = KEYS[6]

local job_id = ARGV[1]
local worker_id = ARGV[2]
local claim_token = ARGV[3]
local completed_at = ARGV[4]
local error_message = ARGV[5]

-- Validate Redis key types before making modifications.

local function valid_type(key, expected)
    local actual = redis.call('TYPE', key).ok

    return actual == expected or actual == 'none'
end

if not valid_type(registered_workers, 'set')
    or not valid_type(heartbeat_key, 'string')
    or not valid_type(job_key, 'hash')
    or not valid_type(processing_queue, 'list')
    or not valid_type(pending_queue, 'list')
    or not valid_type(jobs_index, 'set') then

    return redis.error_reply(
        'DTQ_RECOVERY_DATA_ERROR Invalid Redis key type'
    )
end

-- Ensure that the worker is still registered.

if redis.call(
    'SISMEMBER',
    registered_workers,
    worker_id
) ~= 1 then
    return 0
end

-- Never recover jobs belonging to workers with heartbeats.

if redis.call(
    'EXISTS',
    heartbeat_key
) == 1 then
    return 0
end

-- Verify that the job exists.

if redis.call('EXISTS', job_key) == 0 then

    return redis.error_reply(
        'DTQ_RECOVERY_DATA_ERROR Job does not exist'
    )
end

-- Verify the job is still running.

local status = redis.call(
    'HGET',
    job_key,
    'status'
)

if status ~= 'RUNNING' then
    return 0
end

-- Verify the worker's ownership.

local current_worker = redis.call(
    'HGET',
    job_key,
    'worker_id'
)

if current_worker ~= worker_id then
    return 0
end

-- Verify that this is the same execution attempt.

local current_token = redis.call(
    'HGET',
    job_key,
    'claim_token'
)

if current_token ~= claim_token
    or current_token == '' then
    return 0
end

-- Validate jobs index membership.

if redis.call(
    'SISMEMBER',
    jobs_index,
    job_id
) ~= 1 then

    return redis.error_reply(
        'DTQ_RECOVERY_DATA_ERROR Job missing from index'
    )
end

-- Ensure exactly one processing queue entry exists.

local processing_positions = redis.call(
    'LPOS',
    processing_queue,
    job_id,
    'COUNT',
    2
)

if #processing_positions ~= 1 then

    return redis.error_reply(
        'DTQ_RECOVERY_DATA_ERROR Invalid processing entry'
    )
end

-- Ensure the job is not already in the pending queue.

if redis.call(
    'LPOS',
    pending_queue,
    job_id
) then

    return redis.error_reply(
        'DTQ_RECOVERY_DATA_ERROR Duplicate pending entry'
    )
end

-- Retrieve and validate attempt counters.

local attempts = tonumber(
    redis.call('HGET', job_key, 'attempts')
)

local max_attempts = tonumber(
    redis.call('HGET', job_key, 'max_attempts')
)

if not attempts
    or not max_attempts
    or attempts < 1
    or max_attempts < 1
    or attempts ~= math.floor(attempts)
    or max_attempts ~= math.floor(max_attempts)
    or attempts > max_attempts then

    return redis.error_reply(
        'DTQ_RECOVERY_DATA_ERROR Invalid attempts'
    )
end

-- Recover the job if retry attempts remain.

if attempts < max_attempts then

    redis.call(
        'HSET',
        job_key,
        'status', 'PENDING',
        'worker_id', '',
        'claim_token', '',
        'started_at', '',
        'completed_at', '',
        'result', 'null',
        'error', error_message
    )

    redis.call(
        'LREM',
        processing_queue,
        1,
        job_id
    )

    redis.call(
        'RPUSH',
        pending_queue,
        job_id
    )

    return 1
end

-- Permanently fail the job if attempts are exhausted.

redis.call(
    'HSET',
    job_key,
    'status', 'FAILED',
    'worker_id', '',
    'claim_token', '',
    'completed_at', completed_at,
    'result', 'null',
    'error', error_message
)

redis.call(
    'LREM',
    processing_queue,
    1,
    job_id
)

return 2
"""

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

        self._delayed_queue = delayed_queue

        self._queue = TaskQueue(client)

        self._recover_script = (
            client.register_script(
                _RECOVER_JOB_SCRIPT
            )
        )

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

        # Avoid unnecessary recovery attempts.

        if not self._worker_registry.is_registered_and_dead(
            worker_id
        ):

            return RecoveryResult()

        # Capture a snapshot of the processing queue.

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

            # The job may have changed since the snapshot.

            if job.status != JobStatus.RUNNING:

                continue

            # Only recover the target worker's jobs.

            if job.worker_id != worker_id:

                continue

            if job.claim_token is None:

                raise QueueDataError(
                    f"Running job {job_id} has "
                    "no claim token."
                )

            if self._delayed_queue is not None:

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
                        "Unexpected job status after "
                        "delayed recovery."
                    )

                continue

            keys = [
                job_key(job.id),
                PROCESSING_QUEUE_KEY,
                PENDING_QUEUE_KEY,
                JOBS_INDEX_KEY,
                REGISTERED_WORKERS_KEY,
                worker_heartbeat_key(worker_id),
            ]

            args = [
                str(job.id),
                worker_id_str,
                str(job.claim_token),
                utc_now().isoformat(),
                _RECOVERY_ERROR,
            ]

            try:

                response = self._recover_script(
                    keys=keys,
                    args=args,
                )

            except ResponseError as exc:

                if "DTQ_RECOVERY_DATA_ERROR" in str(exc):

                    raise QueueDataError(
                        str(exc)
                    ) from exc

                raise

            if response == 1:

                requeued += 1

            elif response == 2:

                failed += 1

            elif response != 0:

                raise QueueDataError(
                    "Unexpected response from "
                    "job recovery script."
                )

        # The expired worker cannot claim new jobs.
        # Remove its registration only after recovery.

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