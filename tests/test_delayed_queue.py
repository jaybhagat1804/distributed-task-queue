from uuid import uuid4

import pytest

from common.constants import (
    JobStatus,
    DELAYED_QUEUE_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)

from common.models import Job

from common.queue import (
    TaskQueue,
    JobOwnershipError,
    QueueDataError,
)

from common.worker_registry import (
    WorkerRegistry,
    WorkerLeaseLostError,
)

from common.retry_policy import RetryPolicy
from common.delayed_queue import DelayedRetryQueue


# --------------------------------------------------
# Helper Functions
# --------------------------------------------------

def build_services(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    queue = TaskQueue(redis_db)

    policy = RetryPolicy(
        base_delay_seconds=2,
        max_delay_seconds=60,
        multiplier=2,
    )

    delayed_queue = DelayedRetryQueue(
        client=redis_db,
        retry_policy=policy,
    )

    return registry, queue, delayed_queue


def create_claimed_job(
    registry,
    queue,
    max_attempts=3,
):

    worker_id = uuid4()

    registry.register(worker_id)

    job = queue.enqueue(
        Job(
            type="add",
            data={"a": 10, "b": 20},
            max_attempts=max_attempts,
        )
    )

    claimed_job = queue.claim_job(worker_id)

    assert claimed_job is not None

    assert claimed_job.id == job.id

    assert claimed_job.claim_token is not None

    return worker_id, claimed_job


def redis_time_ms(redis_db):

    seconds, microseconds = redis_db.time()

    return (
        seconds * 1000
        + microseconds // 1000
    )


# --------------------------------------------------
# Test 1: Schedule a Failed Job
# --------------------------------------------------

def test_schedule_failed_job(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    before_ms = redis_time_ms(redis_db)

    response = delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Simulated failure.",
    )

    after_ms = redis_time_ms(redis_db)

    assert response is not None

    assert response["status"] == "PENDING"

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING

    assert stored_job.attempts == 1

    assert stored_job.worker_id is None

    assert stored_job.claim_token is None

    assert stored_job.started_at is None

    assert stored_job.completed_at is None

    assert stored_job.result is None

    assert stored_job.error == "Simulated failure."

    retry_at = delayed.get_retry_at_ms(job.id)

    assert retry_at is not None

    assert before_ms + 2000 <= retry_at

    assert retry_at <= after_ms + 2000

    assert delayed.get_delayed_count() == 1

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert queue.claim_job(worker_id) is None


# --------------------------------------------------
# Test 2: Exponential Delay Calculation
# --------------------------------------------------

@pytest.mark.parametrize(
    "target_attempt,expected_delay",
    [
        (2, 4),
        (3, 8),
    ],
)
def test_exponential_retry_delay(
    redis_db,
    target_attempt,
    expected_delay,
):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
        max_attempts=4,
    )

    # Use the existing immediate retry implementation
    # to prepare the required attempt number.

    for _ in range(target_attempt - 1):

        queue.fail_job(
            job_id=job.id,
            worker_id=worker_id,
            claim_token=job.claim_token,
            error="Preparing retry attempt.",
        )

        job = queue.claim_job(worker_id)

        assert job is not None

    assert job.attempts == target_attempt

    before_ms = redis_time_ms(redis_db)

    delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Simulated failure.",
    )

    after_ms = redis_time_ms(redis_db)

    retry_at = delayed.get_retry_at_ms(job.id)

    assert retry_at is not None

    assert (
        before_ms + expected_delay * 1000
        <= retry_at
    )

    assert (
        retry_at
        <= after_ms + expected_delay * 1000
    )


# --------------------------------------------------
# Test 3: Expired Worker Delayed Recovery
# --------------------------------------------------

def test_expired_worker_delayed_recovery(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    response = delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Worker heartbeat expired.",
        expired_worker=True,
    )

    assert response is not None

    assert response["status"] == "PENDING"

    stored_job = queue.get_job(job.id)

    assert stored_job.attempts == 1

    assert stored_job.worker_id is None

    assert delayed.get_retry_at_ms(
        job.id
    ) is not None

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    # Registration cleanup remains the responsibility
    # of the existing recovery service.

    assert redis_db.sismember(
        REGISTERED_WORKERS_KEY,
        str(worker_id),
    )


# --------------------------------------------------
# Test 4: Healthy Worker Cannot Be Recovered
# --------------------------------------------------

def test_healthy_worker_not_recovered(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    response = delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Simulated orphan recovery.",
        expired_worker=True,
    )

    assert response is None

    assert delayed.get_delayed_count() == 0

    assert (
        queue.get_job(job.id).status
        == JobStatus.RUNNING
    )


# --------------------------------------------------
# Test 5: Invalid Worker Heartbeat Lease
# --------------------------------------------------

def test_expired_worker_cannot_schedule_failure(
    redis_db,
):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    with pytest.raises(WorkerLeaseLostError):

        delayed.transition_failure(
            job_id=job.id,
            worker_id=worker_id,
            claim_token=job.claim_token,
            error="Invalid worker failure.",
        )

    assert delayed.get_delayed_count() == 0

    assert (
        queue.get_job(job.id).status
        == JobStatus.RUNNING
    )


# --------------------------------------------------
# Test 6: Invalid Claim Token
# --------------------------------------------------

def test_invalid_claim_token(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    with pytest.raises(JobOwnershipError):

        delayed.transition_failure(
            job_id=job.id,
            worker_id=worker_id,
            claim_token=uuid4(),
            error="Invalid claim token.",
        )

    assert delayed.get_delayed_count() == 0

    assert (
        queue.get_job(job.id).status
        == JobStatus.RUNNING
    )


# --------------------------------------------------
# Test 7: Exhausted Retry Attempts
# --------------------------------------------------

def test_exhausted_attempts(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
        max_attempts=1,
    )

    response = delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Final execution failure.",
    )

    assert response["status"] == "FAILED"

    failed_job = queue.get_job(job.id)

    assert failed_job.status == JobStatus.FAILED

    assert failed_job.attempts == 1

    assert failed_job.completed_at is not None

    assert failed_job.started_at == job.started_at

    assert failed_job.worker_id is None

    assert failed_job.claim_token is None

    assert failed_job.error is not None

    assert delayed.get_delayed_count() == 0

    assert delayed.get_retry_at_ms(job.id) is None

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0


# --------------------------------------------------
# Test 8: Prevent Duplicate Scheduling
# --------------------------------------------------

def test_duplicate_scheduling(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="First failure.",
    )

    original_score = delayed.get_retry_at_ms(
        job.id
    )

    with pytest.raises(JobOwnershipError):

        delayed.transition_failure(
            job_id=job.id,
            worker_id=worker_id,
            claim_token=job.claim_token,
            error="Duplicate failure.",
        )

    assert delayed.get_delayed_count() == 1

    assert (
        delayed.get_retry_at_ms(job.id)
        == original_score
    )


# --------------------------------------------------
# Test 9: Inspect Due Jobs Without Moving Them
# --------------------------------------------------

def test_due_job_inspection(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    delayed.transition_failure(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Simulated failure.",
    )

    # Simulate a future retry timestamp.

    redis_db.zadd(
        DELAYED_QUEUE_KEY,
        {
            str(job.id):
                redis_time_ms(redis_db) + 60000
        },
    )

    assert delayed.list_due_job_ids() == []

    # Simulate a retry timestamp that has passed.

    redis_db.zadd(
        DELAYED_QUEUE_KEY,
        {
            str(job.id):
                redis_time_ms(redis_db) - 1
        },
    )

    assert delayed.list_due_job_ids() == [
        job.id
    ]

    # Inspection must not remove or promote the job.

    assert delayed.get_delayed_count() == 1

    assert queue.claim_job(worker_id) is None


# --------------------------------------------------
# Test 10: Corrupted Queue Entries
# --------------------------------------------------

def test_corrupted_queue_entries(redis_db):

    registry, queue, delayed = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    # Intentionally introduce an invalid duplicate
    # entry in the isolated test Redis instance.

    redis_db.rpush(
        PENDING_QUEUE_KEY,
        str(job.id),
    )

    with pytest.raises(QueueDataError):

        delayed.transition_failure(
            job_id=job.id,
            worker_id=worker_id,
            claim_token=job.claim_token,
            error="Simulated failure.",
        )

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.RUNNING

    assert stored_job.worker_id == worker_id

    assert delayed.get_delayed_count() == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 1