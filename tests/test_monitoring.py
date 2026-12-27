from datetime import datetime
from uuid import uuid4

from common.constants import (
    PENDING_QUEUE_KEY,
    JobStatus,
)
from common.dead_letter_queue import DeadLetterQueue
from common.delayed_queue import DelayedRetryQueue
from common.models import Job
from common.queue import TaskQueue
from common.retry_policy import RetryPolicy
from common.worker_registry import WorkerRegistry


def create_monitoring_queue(redis_db):

    retry_policy = RetryPolicy(
        base_delay_seconds=60,
        max_delay_seconds=60,
        multiplier=2,
    )

    delayed_queue = DelayedRetryQueue(
        redis_db,
        retry_policy=retry_policy,
    )

    return TaskQueue(
        redis_db,
        delayed_queue=delayed_queue,
    )


def register_worker(redis_db):

    worker_id = uuid4()

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    registry.register(worker_id)

    return worker_id


def enqueue_and_claim(
    queue,
    worker_id,
    *,
    max_attempts=3,
):

    submitted_job = queue.enqueue(
        Job(
            type="add",
            data={
                "a": 10,
                "b": 20,
            },
            max_attempts=max_attempts,
        )
    )

    claimed_job = queue.claim_job(
        worker_id
    )

    assert claimed_job is not None

    assert claimed_job.id == submitted_job.id

    assert claimed_job.status == JobStatus.RUNNING

    assert claimed_job.claim_token is not None

    return claimed_job


def test_empty_monitoring_stats(client):

    response = client.get(
        "/monitoring/stats"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["job_counts"] == {
        "pending": 0,
        "running": 0,
        "done": 0,
        "failed": 0,
        "total": 0,
    }

    assert body["queue_depths"] == {
        "ready": 0,
        "processing": 0,
        "delayed": 0,
        "dead_letter": 0,
    }

    assert body["redriven_jobs"] == 0

    captured_at = datetime.fromisoformat(
        body["captured_at"]
    )

    assert captured_at.utcoffset() is not None


def test_monitoring_stats_mixed_job_states(
    client,
    redis_db,
):

    queue = create_monitoring_queue(
        redis_db
    )

    worker_id = register_worker(
        redis_db
    )

    # Job 1: Successfully completed.

    done_job = enqueue_and_claim(
        queue,
        worker_id,
    )

    queue.complete_job(
        job_id=done_job.id,
        worker_id=worker_id,
        claim_token=done_job.claim_token,
        result=30,
    )

    # Job 2: Permanently failed and moved to DLQ.

    failed_job = enqueue_and_claim(
        queue,
        worker_id,
        max_attempts=1,
    )

    queue.fail_job(
        job_id=failed_job.id,
        worker_id=worker_id,
        claim_token=failed_job.claim_token,
        error="Permanent test failure",
    )

    # Job 3: Failed but eligible for a delayed retry.

    delayed_job = enqueue_and_claim(
        queue,
        worker_id,
        max_attempts=3,
    )

    queue.fail_job(
        job_id=delayed_job.id,
        worker_id=worker_id,
        claim_token=delayed_job.claim_token,
        error="Temporary test failure",
    )

    # Job 4: Currently running.

    running_job = enqueue_and_claim(
        queue,
        worker_id,
    )

    assert running_job.status == JobStatus.RUNNING

    # Job 5: Waiting in the ready queue.

    queue.enqueue(
        Job(
            type="add",
            data={
                "a": 5,
                "b": 10,
            },
            max_attempts=3,
        )
    )

    response = client.get(
        "/monitoring/stats"
    )

    assert response.status_code == 200

    body = response.json()

    expected_job_counts = {
        "pending": 2,
        "running": 1,
        "done": 1,
        "failed": 1,
        "total": 5,
    }

    assert body["job_counts"] == expected_job_counts

    assert body["queue_depths"] == {
        "ready": 1,
        "processing": 1,
        "delayed": 1,
        "dead_letter": 1,
    }

    assert body["redriven_jobs"] == 0

    # Verify backward compatibility.

    original_stats = client.get(
        "/stats"
    )

    assert original_stats.status_code == 200

    assert original_stats.json() == expected_job_counts


def test_monitoring_stats_after_redrive(
    client,
    redis_db,
):

    queue = create_monitoring_queue(
        redis_db
    )

    worker_id = register_worker(
        redis_db
    )

    failed_job = enqueue_and_claim(
        queue,
        worker_id,
        max_attempts=1,
    )

    queue.fail_job(
        job_id=failed_job.id,
        worker_id=worker_id,
        claim_token=failed_job.claim_token,
        error="Test failure before redrive",
    )

    before_response = client.get(
        "/monitoring/stats"
    )

    assert before_response.status_code == 200

    before = before_response.json()

    assert before["job_counts"]["failed"] == 1

    assert before["queue_depths"]["dead_letter"] == 1

    assert before["redriven_jobs"] == 0

    # Redrive the original failed job.

    dlq = DeadLetterQueue(
        redis_db
    )

    new_job_id = dlq.redrive(
        failed_job.id
    )

    assert new_job_id != failed_job.id

    after_response = client.get(
        "/monitoring/stats"
    )

    assert after_response.status_code == 200

    after = after_response.json()

    assert after["job_counts"] == {
        "pending": 1,
        "running": 0,
        "done": 0,
        "failed": 1,
        "total": 2,
    }

    assert after["queue_depths"] == {
        "ready": 1,
        "processing": 0,
        "delayed": 0,
        "dead_letter": 0,
    }

    assert after["redriven_jobs"] == 1

    # Repeated redrive must not increment the count.

    repeated_job_id = dlq.redrive(
        failed_job.id
    )

    assert repeated_job_id == new_job_id

    repeated_response = client.get(
        "/monitoring/stats"
    )

    assert repeated_response.status_code == 200

    repeated = repeated_response.json()

    assert repeated["redriven_jobs"] == 1

    assert repeated["job_counts"]["total"] == 2


def test_monitoring_stats_redis_error(
    client,
    redis_db,
):

    # Intentionally introduce an incorrect Redis
    # data type in the isolated test database.

    redis_db.set(
        PENDING_QUEUE_KEY,
        "invalid-queue-type",
    )

    response = client.get(
        "/monitoring/stats"
    )

    assert response.status_code == 500

    # Internal Redis error details must not leak.

    assert "WRONGTYPE" not in response.text