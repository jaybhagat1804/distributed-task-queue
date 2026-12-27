from uuid import UUID

from redis import Redis
from redis.exceptions import ResponseError

from common.constants import (
    DEAD_LETTER_QUEUE_KEY,
    REDRIVEN_JOBS_KEY,
    JOBS_INDEX_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
    JobStatus,
    job_key,
)

from common.models import Job

from common.queue import (
    TaskQueue,
    QueueDataError,
    JobNotFoundError,
)


class RedriveNotAllowedError(Exception):

    """Raised when a job cannot be redriven."""

_REDRIVE_SCRIPT = """
local source_job_key = KEYS[1]
local new_job_key = KEYS[2]
local dead_letter_queue = KEYS[3]
local jobs_index = KEYS[4]
local pending_queue = KEYS[5]
local processing_queue = KEYS[6]
local delayed_queue = KEYS[7]
local redriven_jobs = KEYS[8]

local source_id = ARGV[1]
local new_id = ARGV[2]

-- Validate Redis key types.

local function valid_type(key, expected)

    local actual = redis.call('TYPE', key).ok

    return actual == expected or actual == 'none'
end

if not valid_type(source_job_key, 'hash')
    or not valid_type(new_job_key, 'hash')
    or not valid_type(dead_letter_queue, 'set')
    or not valid_type(jobs_index, 'set')
    or not valid_type(pending_queue, 'list')
    or not valid_type(processing_queue, 'list')
    or not valid_type(delayed_queue, 'zset')
    or not valid_type(redriven_jobs, 'hash') then

    return redis.error_reply(
        'DTQ_DLQ_DATA_ERROR Invalid Redis key type'
    )
end

-- Return the existing result of a previous redrive.

local existing_redrive = redis.call(
    'HGET',
    redriven_jobs,
    source_id
)

if existing_redrive then
    return existing_redrive
end

-- Verify source job existence.

if redis.call('EXISTS', source_job_key) == 0 then
    return -1
end

-- Only permanently failed DLQ jobs may be redriven.

if redis.call(
    'HGET',
    source_job_key,
    'status'
) ~= 'FAILED'
    or redis.call(
        'SISMEMBER',
        dead_letter_queue,
        source_id
    ) ~= 1 then

    return -2
end

-- Verify source index membership.

if redis.call(
    'SISMEMBER',
    jobs_index,
    source_id
) ~= 1 then

    return redis.error_reply(
        'DTQ_DLQ_DATA_ERROR Missing source index entry'
    )
end

-- Verify the source is not in an executable queue.

if redis.call('LPOS', pending_queue, source_id)
    or redis.call('LPOS', processing_queue, source_id)
    or redis.call('ZSCORE', delayed_queue, source_id) then

    return redis.error_reply(
        'DTQ_DLQ_DATA_ERROR Invalid source queue membership'
    )
end

-- Prevent overwriting an existing job.

if source_id == new_id
    or redis.call('EXISTS', new_job_key) == 1
    or redis.call(
        'SISMEMBER',
        jobs_index,
        new_id
    ) == 1
    or redis.call(
        'SISMEMBER',
        dead_letter_queue,
        new_id
    ) == 1
    or redis.call('LPOS', pending_queue, new_id)
    or redis.call('LPOS', processing_queue, new_id)
    or redis.call('ZSCORE', delayed_queue, new_id) then

    return redis.error_reply(
        'DTQ_DLQ_DATA_ERROR New job ID already exists'
    )
end

-- Validate the new job hash arguments.

if #ARGV < 4
    or (#ARGV - 2) % 2 ~= 0 then

    return redis.error_reply(
        'DTQ_DLQ_DATA_ERROR Invalid job hash arguments'
    )
end

-- Create the fresh job record.

redis.call(
    'HSET',
    new_job_key,
    unpack(ARGV, 3)
)

redis.call(
    'SADD',
    jobs_index,
    new_id
)

redis.call(
    'RPUSH',
    pending_queue,
    new_id
)

-- Record source-to-redrive mapping.

redis.call(
    'HSET',
    redriven_jobs,
    source_id,
    new_id
)

-- Remove original job from the active DLQ.

redis.call(
    'SREM',
    dead_letter_queue,
    source_id
)

return new_id
"""

class DeadLetterQueue:

    def __init__(
        self,
        client: Redis,
    ) -> None:

        self._client = client

        self._queue = TaskQueue(client)

        self._redrive_script = (
            client.register_script(
                _REDRIVE_SCRIPT
            )
        )

    def get_count(self) -> int:

        return self._client.scard(
            DEAD_LETTER_QUEUE_KEY
        )

    def get_job(
        self,
        job_id: UUID | str,
    ) -> Job | None:

        job_id = str(UUID(str(job_id)))

        if not self._client.sismember(
            DEAD_LETTER_QUEUE_KEY,
            job_id,
        ):

            return None

        job = self._queue.get_job(job_id)

        if job is None:

            raise QueueDataError(
                f"DLQ references missing job {job_id}."
            )

        if job.status != JobStatus.FAILED:

            raise QueueDataError(
                f"DLQ job {job_id} "
                "does not have FAILED status."
            )

        return job

    def list_jobs(self) -> list[Job]:

        jobs = []

        seen: set[UUID] = set()

        for raw_job_id in self._client.sscan_iter(
            DEAD_LETTER_QUEUE_KEY
        ):

            try:

                job_id = UUID(raw_job_id)

            except ValueError as exc:

                raise QueueDataError(
                    "Invalid UUID in dead-letter queue."
                ) from exc

            if str(job_id) != raw_job_id:

                raise QueueDataError(
                    "Non-canonical UUID in dead-letter queue."
                )

            if job_id in seen:

                continue

            seen.add(job_id)

            job = self.get_job(job_id)

            if job is not None:

                jobs.append(job)

        return sorted(
            jobs,
            key=lambda job: (
                job.completed_at,
                str(job.id),
            ),
            reverse=True,
        )

    def redrive(
        self,
        source_job_id: UUID | str,
    ) -> UUID:

        source_job_id = UUID(str(source_job_id))

        source_job = self._queue.get_job(
            source_job_id
        )

        if source_job is None:

            raise JobNotFoundError(
                f"Job {source_job_id} does not exist."
            )

        if source_job.status != JobStatus.FAILED:

            raise RedriveNotAllowedError(
                "Only permanently failed jobs "
                "can be redriven."
            )

        # Create a fresh Job model with the original
        # task and payload, but a new UUID.

        new_job = Job(
            type=source_job.type,
            data=source_job.data,
            max_attempts=source_job.max_attempts,
        )

        keys = [
            job_key(source_job.id),
            job_key(new_job.id),
            DEAD_LETTER_QUEUE_KEY,
            JOBS_INDEX_KEY,
            PENDING_QUEUE_KEY,
            PROCESSING_QUEUE_KEY,
            DELAYED_QUEUE_KEY,
            REDRIVEN_JOBS_KEY,
        ]

        args = [
            str(source_job.id),
            str(new_job.id),
        ]

        for name, value in (
            new_job.to_redis_hash().items()
        ):

            args.extend([
                name,
                value,
            ])

        try:

            response = self._redrive_script(
                keys=keys,
                args=args,
            )

        except ResponseError as exc:

            if "DTQ_DLQ_DATA_ERROR" in str(exc):

                raise QueueDataError(
                    str(exc)
                ) from exc

            raise

        if response == -1:

            raise JobNotFoundError(
                f"Job {source_job_id} does not exist."
            )

        if response == -2:

            raise RedriveNotAllowedError(
                "Job is not an active DLQ entry."
            )

        try:

            redriven_id = UUID(str(response))

        except ValueError as exc:

            raise QueueDataError(
                "Unexpected response from redrive script."
            ) from exc

        if self._queue.get_job(redriven_id) is None:

            raise QueueDataError(
                "Redrive references missing job."
            )

        return redriven_id