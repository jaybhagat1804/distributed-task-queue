from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import UUID, uuid4

import pytest

from common.constants import (
    JobStatus,
    DEAD_LETTER_QUEUE_KEY,
    REDRIVEN_JOBS_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
    worker_heartbeat_key,
)

from common.models import Job

from common.queue import (
    TaskQueue,
    QueueDataError,
    JobNotFoundError,
)

from common.worker_registry import WorkerRegistry
from common.retry_policy import RetryPolicy
from common.delayed_queue import DelayedRetryQueue
from common.recovery import JobRecovery

from common.dead_letter_queue import (
    DeadLetterQueue,
    RedriveNotAllowedError,
)


# --------------------------------------------------
# Helper Functions
# --------------------------------------------------

def build_services(
    redis_db,
    use_delay=False,
):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    delayed = None

    if use_delay:

        delayed = DelayedRetryQueue(
            client=redis_db,
            retry_policy=RetryPolicy(
                base_delay_seconds=2,
                max_delay_seconds=60,
                multiplier=2,
            ),
        )

    queue = TaskQueue(
        redis_db,
        delayed_queue=delayed,
    )

    dlq = DeadLetterQueue(redis_db)

    return registry, queue, dlq, delayed


def create_claimed_job(
    registry,
    queue,
    max_attempts=1,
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

    return worker_id, claimed_job


def create_failed_job(
    registry,
    queue,
):

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    failed_job = queue.fail_job(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Simulated permanent failure.",
    )

    assert failed_job.status == JobStatus.FAILED

    return failed_job


# --------------------------------------------------
# Test 1: Permanently Failed Job Enters DLQ
# --------------------------------------------------

@pytest.mark.parametrize(
    "use_delay",
    [False, True],
)
def test_failed_job_enters_dlq(
    redis_db,
    use_delay,
):

    registry, queue, dlq, delayed = build_services(
        redis_db,
        use_delay=use_delay,
    )

    failed_job = create_failed_job(
        registry,
        queue,
    )

    assert dlq.get_count() == 1

    assert redis_db.sismember(
        DEAD_LETTER_QUEUE_KEY,
        str(failed_job.id),
    )

    assert dlq.get_job(
        failed_job.id
    ) == failed_job

    assert dlq.list_jobs() == [
        failed_job
    ]

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.zcard(
        DELAYED_QUEUE_KEY
    ) == 0


# --------------------------------------------------
# Test 2: Crash Recovery Enters DLQ
# --------------------------------------------------

@pytest.mark.parametrize(
    "use_delay",
    [False, True],
)
def test_crash_recovery_enters_dlq(
    redis_db,
    use_delay,
):

    registry, queue, dlq, delayed = build_services(
        redis_db,
        use_delay=use_delay,
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
        max_attempts=1,
    )

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    recovery = JobRecovery(
        client=redis_db,
        worker_registry=registry,
        delayed_queue=delayed,
    )

    result = recovery.recover_worker(
        worker_id
    )

    assert result.failed == 1

    assert result.registration_removed

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.FAILED

    assert dlq.get_count() == 1

    assert dlq.get_job(job.id) == stored_job


# --------------------------------------------------
# Test 3: Retryable Job Must Not Enter DLQ
# --------------------------------------------------

def test_retryable_job_not_in_dlq(redis_db):

    registry, queue, dlq, delayed = build_services(
        redis_db,
        use_delay=True,
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
        max_attempts=3,
    )

    updated_job = queue.fail_job(
        job_id=job.id,
        worker_id=worker_id,
        claim_token=job.claim_token,
        error="Retryable failure.",
    )

    assert updated_job.status == JobStatus.PENDING

    assert dlq.get_count() == 0

    assert delayed.get_delayed_count() == 1


# --------------------------------------------------
# Test 4: Successful Redrive and Job Preservation
# --------------------------------------------------

def test_redrive_failed_job(redis_db):

    registry, queue, dlq, delayed = build_services(
        redis_db
    )

    failed_job = create_failed_job(
        registry,
        queue,
    )

    new_job_id = dlq.redrive(
        failed_job.id
    )

    assert new_job_id != failed_job.id

    new_job = queue.get_job(new_job_id)

    assert new_job is not None

    assert new_job.status == JobStatus.PENDING

    assert new_job.attempts == 0

    assert new_job.max_attempts == (
        failed_job.max_attempts
    )

    assert new_job.type == failed_job.type

    assert new_job.data == failed_job.data

    assert new_job.error is None

    assert new_job.worker_id is None

    assert new_job.claim_token is None

    # Original job remains unchanged.

    assert queue.get_job(
        failed_job.id
    ) == failed_job

    assert dlq.get_count() == 0

    assert dlq.get_job(
        failed_job.id
    ) is None

    # Repeat the redrive request.

    assert dlq.redrive(
        failed_job.id
    ) == new_job_id

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [str(new_job_id)]

    # Verify the replacement job can execute.

    worker_id = uuid4()

    registry.register(worker_id)

    claimed_job = queue.claim_job(
        worker_id
    )

    assert claimed_job.id == new_job_id

    completed_job = queue.complete_job(
        job_id=new_job_id,
        worker_id=worker_id,
        claim_token=claimed_job.claim_token,
        result=30,
    )

    assert completed_job.status == JobStatus.DONE

    assert completed_job.result == 30


# --------------------------------------------------
# Test 5: Concurrent Redrive Requests
# --------------------------------------------------

def test_concurrent_redrive(redis_db):

    registry, queue, dlq, delayed = build_services(
        redis_db
    )

    failed_job = create_failed_job(
        registry,
        queue,
    )

    barrier = Barrier(2)

    def redrive():

        barrier.wait(timeout=5)

        return dlq.redrive(failed_job.id)

    with ThreadPoolExecutor(
        max_workers=2
    ) as executor:

        future_a = executor.submit(redrive)

        future_b = executor.submit(redrive)

        result_a = future_a.result(timeout=10)

        result_b = future_b.result(timeout=10)

    assert result_a == result_b

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [str(result_a)]

    assert redis_db.hget(
        REDRIVEN_JOBS_KEY,
        str(failed_job.id),
    ) == str(result_a)

    assert dlq.get_count() == 0


# --------------------------------------------------
# Test 6: Invalid Redrive Requests
# --------------------------------------------------

def test_invalid_redrive(redis_db):

    registry, queue, dlq, delayed = build_services(
        redis_db
    )

    job = queue.enqueue(
        Job(
            type="add",
            data={"a": 10, "b": 20},
            max_attempts=3,
        )
    )

    with pytest.raises(RedriveNotAllowedError):

        dlq.redrive(job.id)

    with pytest.raises(JobNotFoundError):

        dlq.redrive(uuid4())


# --------------------------------------------------
# Test 7: Prevent Redrive on Corrupted Queue
# --------------------------------------------------

def test_corrupted_dlq_redrive(redis_db):

    registry, queue, dlq, delayed = build_services(
        redis_db
    )

    failed_job = create_failed_job(
        registry,
        queue,
    )

    # Intentionally corrupt isolated test data.

    redis_db.rpush(
        PROCESSING_QUEUE_KEY,
        str(failed_job.id),
    )

    with pytest.raises(QueueDataError):

        dlq.redrive(failed_job.id)

    assert dlq.get_count() == 1

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.hget(
        REDRIVEN_JOBS_KEY,
        str(failed_job.id),
    ) is None


# --------------------------------------------------
# Test 8: Protected DLQ API Endpoints
# --------------------------------------------------

@pytest.fixture
def admin_client(
    monkeypatch,
    request,
):

    monkeypatch.setenv(
        "DTQ_DLQ_ADMIN_TOKEN",
        "test-only-admin-token",
    )

    return request.getfixturevalue("client")


def test_dlq_api(
    redis_db,
    admin_client,
):

    registry, queue, dlq, delayed = build_services(
        redis_db
    )

    failed_job = create_failed_job(
        registry,
        queue,
    )

    response = admin_client.get(
        "/dlq"
    )

    assert response.status_code == 403

    response = admin_client.get(
        "/dlq",
        headers={
            "X-DTQ-Admin-Token": "wrong-token"
        },
    )

    assert response.status_code == 403

    headers = {
        "X-DTQ-Admin-Token": "test-only-admin-token"
    }

    response = admin_client.get(
        "/dlq",
        headers=headers,
    )

    assert response.status_code == 200

    jobs = response.json()

    assert len(jobs) == 1

    assert jobs[0]["id"] == str(failed_job.id)

    assert jobs[0]["error"] == failed_job.error

    response = admin_client.get(
        f"/dlq/{failed_job.id}",
        headers=headers,
    )

    assert response.status_code == 200

    response = admin_client.post(
        f"/dlq/{failed_job.id}/redrive",
        headers=headers,
    )

    assert response.status_code == 202

    redrive_response = response.json()

    new_job_id = UUID(
        redrive_response["job_id"]
    )

    assert redrive_response["source_job_id"] == (
        str(failed_job.id)
    )

    response = admin_client.post(
        f"/dlq/{failed_job.id}/redrive",
        headers=headers,
    )

    assert response.status_code == 202

    assert response.json() == redrive_response

    response = admin_client.get(
        f"/dlq/{failed_job.id}",
        headers=headers,
    )

    assert response.status_code == 404

    response = admin_client.get(
        f"/jobs/{failed_job.id}"
    )

    assert response.json()["status"] == "FAILED"

    response = admin_client.get(
        f"/jobs/{new_job_id}"
    )

    assert response.json()["status"] == "PENDING"


# --------------------------------------------------
# Test 9: Disabled DLQ Administration
# --------------------------------------------------

def test_dlq_admin_disabled(
    monkeypatch,
    request,
):

    monkeypatch.setenv(
        "DTQ_DLQ_ADMIN_TOKEN",
        "",
    )

    client = request.getfixturevalue(
        "client"
    )

    response = client.get("/dlq")

    assert response.status_code == 503