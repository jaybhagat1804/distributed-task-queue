from collections.abc import Iterator
from uuid import UUID
from redis import Redis

from common.constants import (
    PENDING_QUEUE_KEY,
    JOBS_INDEX_KEY,
    JobStatus,
    job_key,
)
from common.models import Job

_SCAN_BATCH_SIZE = 100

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

class QueueDataError(Exception):
    """Raised when stored queue data is inconsistent."""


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

    
    @staticmethod
    def _decode_job(
        job_id: UUID | str,
        record: dict[str, str],
    ) -> Job:

        """Deserialize and validate stored job metadata."""

        try:
            job = Job.from_redis_hash(record)

            if job.id != UUID(str(job_id)):
                raise ValueError(
                    "Stored job ID does not match its Redis key."
                )

        except ValueError as error:
            raise QueueDataError(
                f"Invalid stored metadata for job {job_id}."
            ) from error

        return job

    def get_job(self, job_id: UUID | str) -> Job | None:

        """Retrieve a job by its unique identifier."""

        key = job_key(job_id)

        record = self._client.hgetall(key)

        if not record:
            return None

        return self._decode_job(job_id, record)

    def _iter_job_id_batches(self) -> Iterator[list[str]]:

        """Iterate through registered job IDs in bounded batches."""

        seen: set[str] = set()
        batch: list[str] = []

        for member in self._client.sscan_iter(
            JOBS_INDEX_KEY,
            count=_SCAN_BATCH_SIZE,
        ):

            try:
                job_id = str(UUID(member))

            except ValueError as error:
                raise QueueDataError(
                    f"Invalid job ID in index: {member}"
                ) from error

            if member != job_id:
                raise QueueDataError(
                    f"Non-canonical job ID in index: {member}"
                )

            if job_id in seen:
                continue

            seen.add(job_id)
            batch.append(job_id)

            if len(batch) == _SCAN_BATCH_SIZE:
                yield batch
                batch = []

        if batch:
            yield batch

    def list_jobs(
        self,
        status: JobStatus | None = None,
    ) -> list[Job]:

        """Retrieve registered jobs with optional status filtering."""

        if status is not None:
            status = JobStatus(status)

        jobs: list[Job] = []

        for batch in self._iter_job_id_batches():

            with self._client.pipeline(
                transaction=False
            ) as pipe:

                for job_id in batch:
                    pipe.hgetall(job_key(job_id))

                records = pipe.execute()

            for job_id, record in zip(
                batch,
                records,
                strict=True,
            ):

                if not record:
                    raise QueueDataError(
                        f"Indexed job {job_id} has no metadata."
                    )

                job = self._decode_job(job_id, record)

                if status is None or job.status == status:
                    jobs.append(job)

        jobs.sort(
            key=lambda job: (
                job.created_at,
                str(job.id),
            ),
            reverse=True,
        )

        return jobs

    def get_stats(self) -> dict[str, int]:

        """Calculate registered job counts by execution status."""

        stats = {
            status.value.lower(): 0
            for status in JobStatus
        }

        for batch in self._iter_job_id_batches():

            with self._client.pipeline(
                transaction=False
            ) as pipe:

                for job_id in batch:
                    pipe.hget(
                        job_key(job_id),
                        "status",
                    )

                statuses = pipe.execute()

            for job_id, raw_status in zip(
                batch,
                statuses,
                strict=True,
            ):

                if raw_status is None:
                    raise QueueDataError(
                        f"Missing status for indexed job {job_id}."
                    )

                try:
                    job_status = JobStatus(raw_status)

                except ValueError as error:
                    raise QueueDataError(
                        f"Invalid status for job {job_id}."
                    ) from error

                stats[job_status.value.lower()] += 1

        stats["total"] = sum(stats.values())

        return stats

