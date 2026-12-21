
from redis import Redis

from common.constants import (
    PENDING_QUEUE_KEY,
    JOBS_INDEX_KEY,
    JobStatus,
    job_key,
)
from common.models import Job


_ENQUEUE_SCRIPT = """
local job_type = redis.call("TYPE", KEYS[1]).ok
local index_type = redis.call("TYPE", KEYS[2]).ok
local queue_type = redis.call("TYPE", KEYS[3]).ok

-- Validate Redis key types before performing writes.
if job_type ~= "none" and job_type ~= "hash" then
    return redis.error_reply("DTQ: Invalid job key type")
end

if index_type ~= "none" and index_type ~= "set" then
    return redis.error_reply("DTQ: Invalid job index type")
end

if queue_type ~= "none" and queue_type ~= "list" then
    return redis.error_reply("DTQ: Invalid pending queue type")
end

-- Reject a duplicate job.
if job_type == "hash" then
    return 0
end

-- Detect an inconsistent index entry.
if redis.call("SISMEMBER", KEYS[2], ARGV[1]) == 1 then
    return redis.error_reply("DTQ: Orphaned job index entry")
end

-- Create job metadata.
redis.call("HSET", KEYS[1], unpack(ARGV, 2))

-- Register the job.
redis.call("SADD", KEYS[2], ARGV[1])

-- Add the job to the pending queue.
redis.call("RPUSH", KEYS[3], ARGV[1])

return 1
"""


class JobAlreadyExistsError(Exception):
    """Raised when a job ID has already been registered."""


class TaskQueue:

    def __init__(self, client: Redis):

        self._client = client

        self._enqueue_script = client.register_script(
            _ENQUEUE_SCRIPT
        )

    def enqueue(self, job: Job) -> Job:
        """Atomically register and enqueue a new job."""

        if job.status != JobStatus.PENDING:
            raise ValueError(
                "Only pending jobs can be submitted."
            )

        if job.attempts != 0:
            raise ValueError(
                "A newly submitted job must have zero attempts."
            )

        record = job.to_redis_hash()

        keys = [
            job_key(job.id),
            JOBS_INDEX_KEY,
            PENDING_QUEUE_KEY,
        ]

        args = [str(job.id)]

        for field, value in record.items():
            args.extend([field, value])

        result = self._enqueue_script(
            keys=keys,
            args=args,
        )

        if result == 0:
            raise JobAlreadyExistsError(
                f"Job {job.id} already exists."
            )

        if result != 1:
            raise RuntimeError(
                "Unexpected result from enqueue operation."
            )

        return job
