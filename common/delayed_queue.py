from uuid import UUID

from redis import Redis
from redis.exceptions import ResponseError

from common.constants import (
    DELAYED_QUEUE_KEY,
    JOBS_INDEX_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    REGISTERED_WORKERS_KEY,
    DEAD_LETTER_QUEUE_KEY,
    job_key,
    worker_heartbeat_key,
)

from common.models import utc_now

from common.queue import (
    JobNotFoundError,
    JobOwnershipError,
    QueueDataError,
)

from common.retry_policy import RetryPolicy

from common.worker_registry import WorkerLeaseLostError


_DELAYED_FAILURE_SCRIPT = """
local job_key = KEYS[1]
local processing_queue = KEYS[2]
local pending_queue = KEYS[3]
local delayed_queue = KEYS[4]
local jobs_index = KEYS[5]
local registered_workers = KEYS[6]
local heartbeat_key = KEYS[7]
local dead_letter_queue = KEYS[8]

local job_id = ARGV[1]
local worker_id = ARGV[2]
local claim_token = ARGV[3]
local error_message = ARGV[4]
local completed_at = ARGV[5]
local recovery_mode = ARGV[6]

local base_delay = tonumber(ARGV[7])
local multiplier = tonumber(ARGV[8])
local max_delay = tonumber(ARGV[9])
local retry_mode = ARGV[10]

-- Validate Redis key types before mutation.

local function valid_type(key, expected)
    local actual = redis.call('TYPE', key).ok

    return actual == expected or actual == 'none'
end

if not valid_type(job_key, 'hash')
    or not valid_type(processing_queue, 'list')
    or not valid_type(pending_queue, 'list')
    or not valid_type(delayed_queue, 'zset')
    or not valid_type(jobs_index, 'set')
    or not valid_type(registered_workers, 'set')
    or not valid_type(heartbeat_key, 'string')
    or not valid_type(dead_letter_queue, 'set') then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Invalid Redis key type'
    )
end

-- Validate retry configuration.

if not base_delay
    or not multiplier
    or not max_delay
    or base_delay < 1
    or base_delay > 86400
    or multiplier < 2
    or multiplier > 10
    or max_delay < base_delay
    or max_delay > 86400
    or base_delay ~= math.floor(base_delay)
    or multiplier ~= math.floor(multiplier)
    or max_delay ~= math.floor(max_delay) then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Invalid retry policy'
    )
end

if recovery_mode ~= 'live'
    and recovery_mode ~= 'expired' then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Invalid recovery mode'
    )
end

if retry_mode ~= 'immediate'
    and retry_mode ~= 'delayed' then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Invalid retry mode'
    )
end

-- Retrieve worker registration and heartbeat.

local registered = redis.call(
    'SISMEMBER',
    registered_workers,
    worker_id
)

local heartbeat = redis.call(
    'GET',
    heartbeat_key
)

-- Verify lease conditions.

if recovery_mode == 'live' then

    -- Normal task failure: worker must own a valid lease.

    if registered ~= 1
        or heartbeat ~= worker_id then
        return -3
    end

else

    -- Orphan recovery: worker must be expired.

    if registered ~= 1 or heartbeat then
        return 0
    end
end

-- Verify job existence.

if redis.call('EXISTS', job_key) == 0 then

    if recovery_mode == 'expired' then

        return redis.error_reply(
            'DTQ_DELAYED_DATA_ERROR Missing orphaned job'
        )
    end

    return -1
end

-- Verify job status and execution ownership.

local status = redis.call(
    'HGET', job_key, 'status'
)

local current_worker = redis.call(
    'HGET', job_key, 'worker_id'
)

local current_token = redis.call(
    'HGET', job_key, 'claim_token'
)

if status ~= 'RUNNING'
    or current_worker ~= worker_id
    or current_token ~= claim_token
    or current_token == '' then

    if recovery_mode == 'expired' then
        return 0
    end

    return -2
end

-- Verify job index membership.

if redis.call(
    'SISMEMBER',
    jobs_index,
    job_id
) ~= 1 then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Missing jobs index entry'
    )
end

-- Verify exactly one processing queue entry.

local processing_positions = redis.call(
    'LPOS',
    processing_queue,
    job_id,
    'COUNT',
    2
)

if #processing_positions ~= 1 then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Invalid processing entry'
    )
end

-- Prevent duplicate queue entries.

if redis.call('LPOS', pending_queue, job_id)
    or redis.call('ZSCORE', delayed_queue, job_id)
    or redis.call(
        'SISMEMBER',
        dead_letter_queue,
        job_id
    ) == 1 then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Duplicate queue entry'
    )
end

-- Validate attempt counters.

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
    or attempts > max_attempts
    or attempts ~= math.floor(attempts)
    or max_attempts ~= math.floor(max_attempts) then

    return redis.error_reply(
        'DTQ_DELAYED_DATA_ERROR Invalid attempts'
    )
end

-- Schedule delayed retry if attempts remain.

if attempts < max_attempts then

    -- Calculate capped exponential backoff.

    local delay = base_delay

    for i = 1, attempts - 1 do

        if delay >= max_delay then
            break
        end

        delay = math.min(
            delay * multiplier,
            max_delay
        )
    end

    -- Obtain the authoritative Redis server time.

    local server_time = redis.call('TIME')

    local now_ms =
        tonumber(server_time[1]) * 1000
        + math.floor(
            tonumber(server_time[2]) / 1000
        )

    local retry_at_ms =
        now_ms + delay * 1000

    -- Update the job record.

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

    -- Remove from the processing queue.

    redis.call(
        'LREM',
        processing_queue,
        1,
        job_id
    )

    -- Insert into the delayed Sorted Set.

    if retry_mode == 'delayed' then

        redis.call(
            'ZADD',
            delayed_queue,
            retry_at_ms,
            job_id
        )

    else

        redis.call(
            'RPUSH',
            pending_queue,
            job_id
        )

    end

else

    -- Permanently fail exhausted jobs.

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

    -- Atomically insert the job into the DLQ.

    redis.call(
        'SADD',
        dead_letter_queue,
        job_id
    )

end

-- Return the updated job record atomically.

return redis.call(
    'HGETALL',
    job_key
)
"""

_PROMOTE_JOB_SCRIPT = """
local job_key = KEYS[1]
local delayed_queue = KEYS[2]
local pending_queue = KEYS[3]
local processing_queue = KEYS[4]
local jobs_index = KEYS[5]

local job_id = ARGV[1]

-- Validate Redis key types.

local function valid_type(key, expected)

    local actual = redis.call('TYPE', key).ok

    return actual == expected or actual == 'none'
end

if not valid_type(job_key, 'hash')
    or not valid_type(delayed_queue, 'zset')
    or not valid_type(pending_queue, 'list')
    or not valid_type(processing_queue, 'list')
    or not valid_type(jobs_index, 'set') then

    return redis.error_reply(
        'DTQ_PROMOTION_DATA_ERROR Invalid Redis key type'
    )
end

-- Verify delayed queue membership.

local retry_score = redis.call(
    'ZSCORE',
    delayed_queue,
    job_id
)

if not retry_score then
    return 0
end

-- Validate the scheduled timestamp.

local retry_at_ms = tonumber(retry_score)

if not retry_at_ms
    or retry_at_ms < 0
    or retry_at_ms == math.huge
    or retry_at_ms ~= math.floor(retry_at_ms) then

    return redis.error_reply(
        'DTQ_PROMOTION_DATA_ERROR Invalid retry timestamp'
    )
end

-- Obtain current Redis server time.

local server_time = redis.call('TIME')

local now_ms =
    tonumber(server_time[1]) * 1000
    + math.floor(
        tonumber(server_time[2]) / 1000
    )

-- Job is not yet eligible for promotion.

if retry_at_ms > now_ms then
    return 0
end

-- Verify that the job exists and is indexed.

if redis.call('EXISTS', job_key) == 0
    or redis.call(
        'SISMEMBER',
        jobs_index,
        job_id
    ) ~= 1 then

    return redis.error_reply(
        'DTQ_PROMOTION_DATA_ERROR Missing job record'
    )
end

-- Verify the current job state.

local status = redis.call(
    'HGET',
    job_key,
    'status'
)

local worker_id = redis.call(
    'HGET',
    job_key,
    'worker_id'
)

local claim_token = redis.call(
    'HGET',
    job_key,
    'claim_token'
)

if status ~= 'PENDING'
    or worker_id ~= ''
    or claim_token ~= '' then

    return redis.error_reply(
        'DTQ_PROMOTION_DATA_ERROR Invalid job state'
    )
end

-- Validate attempt counters.

local attempts = tonumber(
    redis.call('HGET', job_key, 'attempts')
)

local max_attempts = tonumber(
    redis.call('HGET', job_key, 'max_attempts')
)

if not attempts
    or not max_attempts
    or attempts < 1
    or attempts >= max_attempts
    or attempts ~= math.floor(attempts)
    or max_attempts ~= math.floor(max_attempts) then

    return redis.error_reply(
        'DTQ_PROMOTION_DATA_ERROR Invalid attempts'
    )
end

-- Prevent duplicate queue entries.

if redis.call('LPOS', pending_queue, job_id)
    or redis.call('LPOS', processing_queue, job_id) then

    return redis.error_reply(
        'DTQ_PROMOTION_DATA_ERROR Duplicate queue entry'
    )
end

-- Atomically transfer the job to the pending queue.

redis.call(
    'ZREM',
    delayed_queue,
    job_id
)

redis.call(
    'RPUSH',
    pending_queue,
    job_id
)

return 1
"""

class DelayedRetryQueue:

    def __init__(
        self,
        client: Redis,
        retry_policy: RetryPolicy | None = None,
    ) -> None:

        self._client = client

        self._delay_enabled = retry_policy is not None

        self._retry_policy = (
            retry_policy
            if retry_policy is not None
            else RetryPolicy(
                base_delay_seconds=1,
                max_delay_seconds=1,
                multiplier=2,
            )
        )

        self._failure_script = (
            client.register_script(
                _DELAYED_FAILURE_SCRIPT
            )
        )

        self._promotion_script = (
            client.register_script(
                _PROMOTE_JOB_SCRIPT
            )
        )

    def transition_failure(
        self,
        job_id: UUID | str,
        worker_id: UUID | str,
        claim_token: UUID | str,
        error: str,
        *,
        expired_worker: bool = False,
    ) -> dict[str, str] | None:

        job_id = str(UUID(str(job_id)))

        worker_id = str(UUID(str(worker_id)))

        claim_token = str(UUID(str(claim_token)))

        if not isinstance(error, str) or not error.strip():

            raise ValueError(
                "Failure error must be a non-empty string."
            )

        keys = [
            job_key(job_id),
            PROCESSING_QUEUE_KEY,
            PENDING_QUEUE_KEY,
            DELAYED_QUEUE_KEY,
            JOBS_INDEX_KEY,
            REGISTERED_WORKERS_KEY,
            worker_heartbeat_key(worker_id),
            DEAD_LETTER_QUEUE_KEY,
        ]

        args = [
            job_id,
            worker_id,
            claim_token,
            error.strip(),
            utc_now().isoformat(),
            (
                "expired"
                if expired_worker
                else "live"
            ),
            self._retry_policy.base_delay_seconds,
            self._retry_policy.multiplier,
            self._retry_policy.max_delay_seconds,
            (
                "delayed"
                if self._delay_enabled
                else "immediate"
            ),
        ]

        try:

            response = self._failure_script(
                keys=keys,
                args=args,
            )

        except ResponseError as exc:

            if "DTQ_DELAYED_DATA_ERROR" in str(exc):

                raise QueueDataError(
                    str(exc)
                ) from exc

            raise

        if response == 0:

            return None

        if response == -1:

            raise JobNotFoundError(
                f"Job {job_id} does not exist."
            )

        if response == -2:

            raise JobOwnershipError(
                f"Cannot update job {job_id}: "
                "invalid status or execution ownership."
            )

        if response == -3:

            raise WorkerLeaseLostError(
                f"Worker {worker_id} "
                "does not own a valid heartbeat lease."
            )

        if (
            not isinstance(response, list)
            or not response
            or len(response) % 2 != 0
        ):

            raise QueueDataError(
                "Unexpected response from "
                "delayed failure script."
            )

        return dict(
            zip(
                response[::2],
                response[1::2],
                strict=True,
            )
        )

    def get_retry_at_ms(
        self,
        job_id: UUID | str,
    ) -> int | None:

        job_id = str(UUID(str(job_id)))

        score = self._client.zscore(
            DELAYED_QUEUE_KEY,
            job_id,
        )

        if score is None:

            return None

        if not score.is_integer():

            raise QueueDataError(
                f"Invalid retry timestamp for job {job_id}."
            )

        return int(score)

    def get_delayed_count(self) -> int:

        return self._client.zcard(
            DELAYED_QUEUE_KEY
        )

    def list_due_job_ids(
        self,
        limit: int = 100,
    ) -> list[UUID]:

        if type(limit) is not int or limit < 1:

            raise ValueError(
                "Limit must be a positive integer."
            )

        seconds, microseconds = self._client.time()

        now_ms = (
            seconds * 1000
            + microseconds // 1000
        )

        job_ids = self._client.zrangebyscore(
            DELAYED_QUEUE_KEY,
            min="-inf",
            max=now_ms,
            start=0,
            num=limit,
        )

        return [
            UUID(job_id)
            for job_id in job_ids
        ]

    def promote_due_job(
        self,
        job_id: UUID | str,
    ) -> bool:

        job_id = str(UUID(str(job_id)))

        keys = [
            job_key(job_id),
            DELAYED_QUEUE_KEY,
            PENDING_QUEUE_KEY,
            PROCESSING_QUEUE_KEY,
            JOBS_INDEX_KEY,
        ]

        args = [
            job_id,
        ]

        try:

            response = self._promotion_script(
                keys=keys,
                args=args,
            )

        except ResponseError as exc:

            if "DTQ_PROMOTION_DATA_ERROR" in str(exc):

                raise QueueDataError(
                    str(exc)
                ) from exc

            raise

        if response == 0:

            return False

        if response == 1:

            return True

        raise QueueDataError(
            "Unexpected response from promotion script."
        )