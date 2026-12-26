from typing import TYPE_CHECKING
import json

from collections.abc import Iterator
from uuid import UUID, uuid4

from pydantic import JsonValue, TypeAdapter
from redis import Redis

from common.constants import (
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    JOBS_INDEX_KEY,
    JobStatus,
    job_key,
)
from common.models import Job, utc_now
from uuid import UUID

from redis.exceptions import ResponseError

from common.constants import (
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)

from common.worker_registry import WorkerLeaseLostError
if TYPE_CHECKING:
    from common.delayed_queue import DelayedRetryQueue

_SCAN_BATCH_SIZE = 100
_MAX_CLAIM_RETRIES = 8
_RESULT_ADAPTER = TypeAdapter(JsonValue)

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

_WORKER_LEASE_GUARD = """
local lease_registry_key = KEYS[#KEYS - 1]
local lease_heartbeat_key = KEYS[#KEYS]
local lease_worker_id = ARGV[#ARGV]

if redis.call(
    'SISMEMBER',
    lease_registry_key,
    lease_worker_id
) ~= 1 then
    return redis.error_reply('DTQ_WORKER_LEASE_LOST')
end

local lease_value = redis.call(
    'GET',
    lease_heartbeat_key
)

if lease_value ~= lease_worker_id then
    return redis.error_reply('DTQ_WORKER_LEASE_LOST')
end

"""

_CLAIM_SCRIPT = """
-- Check whether the candidate is still at the queue head.
local head = redis.call("LINDEX", KEYS[1], 0)

if head ~= ARGV[1] then
    return 0
end

-- Validate the destination queue and metadata keys.
local processing_type = redis.call("TYPE", KEYS[2]).ok
local job_type = redis.call("TYPE", KEYS[3]).ok
local index_type = redis.call("TYPE", KEYS[4]).ok

if processing_type ~= "none" and processing_type ~= "list" then
    return redis.error_reply("DTQ: Invalid processing queue type")
end

if job_type ~= "hash" then
    return redis.error_reply("DTQ: Missing or invalid job metadata")
end

if index_type ~= "set" then
    return redis.error_reply("DTQ: Invalid job index")
end

if redis.call("SISMEMBER", KEYS[4], ARGV[1]) ~= 1 then
    return redis.error_reply("DTQ: Job is missing from index")
end

-- Fetch the fields required for claim validation.
local fields = redis.call(
    "HMGET",
    KEYS[3],
    "id",
    "status",
    "attempts",
    "max_attempts",
    "worker_id",
    "claim_token",
    "started_at",
    "completed_at",
    "result",
    "error"
)

local stored_id = fields[1]
local status = fields[2]
local attempts_raw = fields[3]
local max_attempts_raw = fields[4]

-- Validate the job identity and status.
if stored_id ~= ARGV[1] then
    return redis.error_reply("DTQ: Job ID mismatch")
end

if status ~= "PENDING" then
    return redis.error_reply("DTQ: Job is not pending")
end

-- Validate integer attempt counters.
if not attempts_raw or not max_attempts_raw then
    return redis.error_reply("DTQ: Missing attempt counters")
end

if not string.match(attempts_raw, "^%d+$")
    or not string.match(max_attempts_raw, "^%d+$") then

    return redis.error_reply("DTQ: Invalid attempt counters")
end

local attempts = tonumber(attempts_raw)
local max_attempts = tonumber(max_attempts_raw)

if not attempts or not max_attempts
    or max_attempts > 9007199254740991
    or max_attempts < 1
    or attempts >= max_attempts then

    return redis.error_reply("DTQ: Invalid or exhausted attempts")
end

-- Validate pending-state invariants.
if fields[5] ~= "" or fields[6] ~= ""
    or fields[7] ~= "" or fields[8] ~= ""
    or fields[9] ~= "null" then

    return redis.error_reply("DTQ: Invalid pending job state")
end

local previous_error = fields[10]

if not previous_error
    or (attempts == 0 and previous_error ~= "")
    or (attempts > 0 and previous_error == "") then

    return redis.error_reply("DTQ: Invalid pending error state")
end

-- Increment the execution attempt.
redis.call("HINCRBY", KEYS[3], "attempts", 1)

-- Assign ownership and update execution state.
redis.call(
    "HSET",
    KEYS[3],
    "status", "RUNNING",
    "worker_id", ARGV[2],
    "claim_token", ARGV[3],
    "started_at", ARGV[4],
    "error", ""
)

-- Move the claimed job into the processing queue.
redis.call(
    "LMOVE",
    KEYS[1],
    KEYS[2],
    "LEFT",
    "RIGHT"
)

-- Return the updated job metadata.
return redis.call("HGETALL", KEYS[3])
"""

_COMPLETE_SCRIPT = """
-- Validate the job metadata key.
local job_type = redis.call("TYPE", KEYS[1]).ok

if job_type == "none" then
    return 0
end

if job_type ~= "hash" then
    return redis.error_reply("DTQ: Invalid job metadata type")
end

-- Read the current execution state.
local fields = redis.call(
    "HMGET",
    KEYS[1],
    "id",
    "status",
    "worker_id",
    "claim_token",
    "started_at",
    "completed_at",
    "result",
    "error",
    "attempts",
    "max_attempts"
)

local stored_id = fields[1]
local status = fields[2]
local stored_worker = fields[3]
local stored_token = fields[4]

-- Validate job identity.
if stored_id ~= ARGV[1] then
    return redis.error_reply("DTQ: Job ID mismatch")
end

-- Only a running job can be completed.
if status ~= "RUNNING" then

    if status == "PENDING"
        or status == "DONE"
        or status == "FAILED" then
        return -1
    end

    return redis.error_reply("DTQ: Invalid job status")
end

-- Verify execution ownership.
if stored_worker ~= ARGV[2]
    or stored_token ~= ARGV[3] then

    return -1
end

-- Validate running-state invariants.
if not fields[5]
    or fields[5] == ""
    or fields[6] ~= ""
    or fields[7] ~= "null"
    or fields[8] ~= "" then

    return redis.error_reply("DTQ: Invalid running job state")
end

-- Validate attempt counters.
local attempts_raw = fields[9]
local max_attempts_raw = fields[10]

if not attempts_raw or not max_attempts_raw
    or not string.match(attempts_raw, "^%d+$")
    or not string.match(max_attempts_raw, "^%d+$") then

    return redis.error_reply("DTQ: Invalid attempt counters")
end

local attempts = tonumber(attempts_raw)
local max_attempts = tonumber(max_attempts_raw)

if not attempts or not max_attempts
    or attempts < 1
    or max_attempts > 9007199254740991
    or attempts > max_attempts then

    return redis.error_reply("DTQ: Invalid attempt state")
end

-- Validate the processing queue and job index.
local processing_type = redis.call("TYPE", KEYS[2]).ok
local index_type = redis.call("TYPE", KEYS[3]).ok

if processing_type ~= "list" then
    return redis.error_reply("DTQ: Invalid processing queue")
end

if index_type ~= "set" then
    return redis.error_reply("DTQ: Invalid job index")
end

if redis.call("SISMEMBER", KEYS[3], ARGV[1]) ~= 1 then
    return redis.error_reply("DTQ: Job missing from index")
end

-- The job must occur exactly once in processing.
local positions = redis.call(
    "LPOS",
    KEYS[2],
    ARGV[1],
    "COUNT",
    2
)

if #positions ~= 1 then
    return redis.error_reply(
        "DTQ: Invalid processing queue membership"
    )
end

-- Save result and transition to DONE.
redis.call(
    "HSET",
    KEYS[1],
    "status", "DONE",
    "result", ARGV[4],
    "completed_at", ARGV[5],
    "worker_id", "",
    "claim_token", "",
    "error", ""
)

-- Acknowledge by removing the processing entry.
redis.call(
    "LREM",
    KEYS[2],
    1,
    ARGV[1]
)

-- Return the updated metadata.
return redis.call("HGETALL", KEYS[1])
"""


_FAIL_SCRIPT = """
-- Validate the job metadata key.
local job_type = redis.call("TYPE", KEYS[1]).ok

if job_type == "none" then
    return 0
end

if job_type ~= "hash" then
    return redis.error_reply("DTQ: Invalid job metadata type")
end

-- Read the current execution metadata.
local fields = redis.call(
    "HMGET",
    KEYS[1],
    "id",
    "status",
    "worker_id",
    "claim_token",
    "started_at",
    "completed_at",
    "result",
    "error",
    "attempts",
    "max_attempts"
)

local stored_id = fields[1]
local status = fields[2]
local stored_worker = fields[3]
local stored_token = fields[4]

-- Validate job identity.
if stored_id ~= ARGV[1] then
    return redis.error_reply("DTQ: Job ID mismatch")
end

-- Only running jobs can report execution failure.
if status ~= "RUNNING" then

    if status == "PENDING"
        or status == "DONE"
        or status == "FAILED" then

        return -1
    end

    return redis.error_reply("DTQ: Invalid job status")
end

-- Verify worker ownership.
if stored_worker ~= ARGV[2]
    or stored_token ~= ARGV[3] then

    return -1
end

-- Validate running-state invariants.
if not fields[5]
    or fields[5] == ""
    or fields[6] ~= ""
    or fields[7] ~= "null"
    or fields[8] ~= "" then

    return redis.error_reply("DTQ: Invalid running job state")
end

-- Validate attempt counters.
local attempts_raw = fields[9]
local max_attempts_raw = fields[10]

if not attempts_raw or not max_attempts_raw
    or not string.match(attempts_raw, "^%d+$")
    or not string.match(max_attempts_raw, "^%d+$") then

    return redis.error_reply("DTQ: Invalid attempt counters")
end

local attempts = tonumber(attempts_raw)
local max_attempts = tonumber(max_attempts_raw)

if not attempts or not max_attempts
    or attempts < 1
    or max_attempts > 9007199254740991
    or attempts > max_attempts then

    return redis.error_reply("DTQ: Invalid attempt state")
end

-- Determine whether the job can be retried.
local should_retry = attempts < max_attempts

-- Validate the processing queue.
local processing_type = redis.call("TYPE", KEYS[2]).ok

if processing_type ~= "list" then
    return redis.error_reply("DTQ: Invalid processing queue")
end

-- Validate the pending queue if needed.
if should_retry then

    local pending_type = redis.call("TYPE", KEYS[3]).ok

    if pending_type ~= "none" and pending_type ~= "list" then
        return redis.error_reply("DTQ: Invalid pending queue")
    end
end

-- Validate the job index.
local index_type = redis.call("TYPE", KEYS[4]).ok

if index_type ~= "set" then
    return redis.error_reply("DTQ: Invalid job index")
end

if redis.call("SISMEMBER", KEYS[4], ARGV[1]) ~= 1 then
    return redis.error_reply("DTQ: Job missing from index")
end

-- Verify exactly one processing entry exists.
local positions = redis.call(
    "LPOS",
    KEYS[2],
    ARGV[1],
    "COUNT",
    2
)

if #positions ~= 1 then
    return redis.error_reply(
        "DTQ: Invalid processing queue membership"
    )
end

-- Ensure a failure reason is supplied.
if ARGV[4] == "" then
    return redis.error_reply("DTQ: Missing failure reason")
end

-- Determine the next execution state.
local next_status = "FAILED"
local next_started_at = fields[5]
local next_completed_at = ARGV[5]

if should_retry then

    next_status = "PENDING"
    next_started_at = ""
    next_completed_at = ""
end

-- Update the job metadata.
redis.call(
    "HSET",
    KEYS[1],
    "status", next_status,
    "worker_id", "",
    "claim_token", "",
    "result", "null",
    "error", ARGV[4],
    "started_at", next_started_at,
    "completed_at", next_completed_at
)

-- Remove the previous execution from processing.
redis.call(
    "LREM",
    KEYS[2],
    1,
    ARGV[1]
)

-- Requeue only if another attempt is permitted.
if should_retry then

    redis.call(
        "RPUSH",
        KEYS[3],
        ARGV[1]
    )
end

-- Return the updated job metadata.
return redis.call("HGETALL", KEYS[1])
"""


class JobAlreadyExistsError(Exception):
    """Raised when a job ID has already been registered."""

class QueueDataError(Exception):
    """Raised when stored queue data is inconsistent."""

class ClaimContentionError(Exception):
    """Raised when repeated claim contention exceeds the limit."""

class JobNotFoundError(Exception):
    """Raised when the requested job does not exist."""

class JobOwnershipError(Exception):
    """Raised when a job is not running or ownership is invalid."""


class TaskQueue:

    def __init__(
        self,
        client: Redis,
        *,
        delayed_queue: "DelayedRetryQueue | None" = None,
    ) -> None:

        self._client = client

        # NEW: Store the delayed retry queue.
        self._delayed_queue = delayed_queue

        self._enqueue_script = client.register_script(
            _ENQUEUE_SCRIPT
        )

        self._claim_script = client.register_script(
            _WORKER_LEASE_GUARD + _CLAIM_SCRIPT
        )

        self._complete_script = client.register_script(
            _WORKER_LEASE_GUARD + _COMPLETE_SCRIPT
        )

        self._fail_script = client.register_script(
            _WORKER_LEASE_GUARD + _FAIL_SCRIPT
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
    
    def claim_job(
        self,
        worker_id: UUID | str,
    ) -> Job | None:

        """Atomically claim the oldest available pending job."""

        worker_id = str(UUID(str(worker_id)))

        for _ in range(_MAX_CLAIM_RETRIES):

            candidate = self._client.lindex(
                PENDING_QUEUE_KEY,
                0,
            )

            if candidate is None:
                return None

            try:
                canonical_id = str(UUID(candidate))

            except ValueError as error:
                raise QueueDataError(
                    f"Invalid job ID in pending queue: {candidate}"
                ) from error

            if candidate != canonical_id:
                raise QueueDataError(
                    f"Non-canonical pending job ID: {candidate}"
                )

            claim_token = str(uuid4())

            keys = [
                PENDING_QUEUE_KEY,
                PROCESSING_QUEUE_KEY,
                job_key(candidate),
                JOBS_INDEX_KEY,
            ]

            args = [
                candidate,
                worker_id,
                claim_token,
                utc_now().isoformat(),
            ]

            result = _call_with_worker_lease(
                self._claim_script,
                worker_id=worker_id,
                keys=keys,
                args=args,
            )

            # Another worker claimed this candidate first.
            if result == 0:
                continue

            # HGETALL inside Lua returns field-value pairs.
            if not isinstance(result, list) or len(result) % 2 != 0:
                raise QueueDataError(
                    "Unexpected response from claim script."
                )

            record = dict(
                zip(
                    result[::2],
                    result[1::2],
                    strict=True,
                )
            )

            return self._decode_job(
                candidate,
                record,
            )

        raise ClaimContentionError(
            "Unable to claim a job due to repeated contention."
        )

    
    def complete_job(
        self,
        job_id: UUID | str,
        worker_id: UUID | str,
        claim_token: UUID | str,
        result: JsonValue,
    ) -> Job:

        """Atomically acknowledge a successfully executed job."""

        job_id = str(UUID(str(job_id)))
        worker_id = str(UUID(str(worker_id)))
        claim_token = str(UUID(str(claim_token)))

        validated_result = _RESULT_ADAPTER.validate_python(
            result
        )

        serialized_result = json.dumps(
            validated_result,
            allow_nan=False,
        )

        keys = [
            job_key(job_id),
            PROCESSING_QUEUE_KEY,
            JOBS_INDEX_KEY,
        ]

        args = [
            job_id,
            worker_id,
            claim_token,
            serialized_result,
            utc_now().isoformat(),
        ]

        response = _call_with_worker_lease(
            self._complete_script,
            worker_id=worker_id,
            keys=keys,
            args=args,
        )

        if response == 0:
            raise JobNotFoundError(
                f"Job {job_id} does not exist."
            )

        if response == -1:
            raise JobOwnershipError(
                f"Cannot complete job {job_id}: "
                "invalid status or execution ownership."
            )

        if not isinstance(response, list) or len(response) % 2 != 0:
            raise QueueDataError(
                "Unexpected response from completion script."
            )

        record = dict(
            zip(
                response[::2],
                response[1::2],
                strict=True,
            )
        )

        return self._decode_job(
            job_id,
            record,
        )
    
    def fail_job(
        self,
        job_id: UUID | str,
        worker_id: UUID | str,
        claim_token: UUID | str,
        error: str,
    ) -> Job:

        """Atomically handle failure of a claimed job."""

        job_id = str(UUID(str(job_id)))
        worker_id = str(UUID(str(worker_id)))
        claim_token = str(UUID(str(claim_token)))

        if not isinstance(error, str):
            raise TypeError(
                "Failure reason must be a string."
            )

        error = error.strip()

        if not error:
            raise ValueError(
                "Failure reason cannot be empty."
            )

        if self._delayed_queue is not None:
            record = self._delayed_queue.transition_failure(
                job_id = job_id,
                worker_id = worker_id,
                claim_token = claim_token,
                error = error,
            )

            if record is None:
                raise QueueDataError(
                    "Unexpected skipped live failure transition."
                )
            return self._decode_job(
                job_id,
                record,
            )

        keys = [
            job_key(job_id),
            PROCESSING_QUEUE_KEY,
            PENDING_QUEUE_KEY,
            JOBS_INDEX_KEY,
        ]

        args = [
            job_id,
            worker_id,
            claim_token,
            error,
            utc_now().isoformat(),
        ]

        response = _call_with_worker_lease(
            self._fail_script,
            worker_id=worker_id,
            keys=keys,
            args=args,
        )

        if response == 0:
            raise JobNotFoundError(
                f"Job {job_id} does not exist."
            )

        if response == -1:
            raise JobOwnershipError(
                f"Cannot fail job {job_id}: "
                "invalid status or execution ownership."
            )

        if not isinstance(response, list) or len(response) % 2 != 0:
            raise QueueDataError(
                "Unexpected response from failure script."
            )

        record = dict(
            zip(
                response[::2],
                response[1::2],
                strict=True,
            )
        )

        return self._decode_job(
            job_id,
            record,
        )

def _call_with_worker_lease(
    script,
    *,
    keys,
    args,
    worker_id,
    **kwargs,
):
    worker_id_str = str(UUID(str(worker_id)))

    try:
        return script(
            keys=[
                *keys,
                REGISTERED_WORKERS_KEY,
                worker_heartbeat_key(worker_id_str),
            ],
            args=[
                *args,
                worker_id_str,
            ],
            **kwargs,
        )

    except ResponseError as exc:
        if "DTQ_WORKER_LEASE_LOST" in str(exc):
            raise WorkerLeaseLostError(
                f"Worker {worker_id_str} "
                "does not own a valid heartbeat lease."
            ) from exc

        raise