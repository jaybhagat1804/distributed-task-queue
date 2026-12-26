from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from common.constants import (
    JobStatus,
    DELAYED_QUEUE_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    worker_heartbeat_key,
)

from common.models import Job
from common.queue import TaskQueue, QueueDataError
from common.worker_registry import WorkerRegistry
from common.retry_policy import RetryPolicy
from common.delayed_queue import DelayedRetryQueue
from common.recovery import JobRecovery

from scheduler.scheduler import Scheduler


# --------------------------------------------------
# Helper Functions
# --------------------------------------------------

def build_services(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    policy = RetryPolicy(
        base_delay_seconds=2,
        max_delay_seconds=60,
        multiplier=2,
    )

    delayed = DelayedRetryQueue(
        client=redis_db,
        retry_policy=policy,
    )

    queue = TaskQueue(
        redis_db,
        delayed_queue=delayed,
    )

    scheduler = Scheduler(
        delayed_queue=delayed,
        interval_seconds=0.5,
        batch_size=100,
    )

    return registry, queue, delayed, scheduler


def create_scheduled_job(registry, queue):

    worker_id = uuid4()

    registry.register(worker_id)

    job = queue.enqueue(
        Job(
            type="add",
            data={"a": 10, "b": 20},
            max_attempts=3,
        )
    )

    claimed_job = queue.claim_job(worker_id)

    assert claimed_job is not None

    scheduled_job = queue.fail_job(
        job_id=claimed_job.id,
        worker_id=worker_id,
        claim_token=claimed_job.claim_token,
        error="Simulated failure.",
    )

    return worker_id, scheduled_job


def redis_time_ms(redis_db):

    seconds, microseconds = redis_db.time()

    return (
        seconds * 1000
        + microseconds // 1000
    )


def make_job_due(redis_db, job_id):

    redis_db.zadd(
        DELAYED_QUEUE_KEY,
        {
            str(job_id):
                redis_time_ms(redis_db) - 1
        },
    )


# --------------------------------------------------
# Test 1: Prevent Early Promotion
# --------------------------------------------------

def test_job_not_yet_due(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    worker_id, job = create_scheduled_job(
        registry,
        queue,
    )

    redis_db.zadd(
        DELAYED_QUEUE_KEY,
        {
            str(job.id):
                redis_time_ms(redis_db) + 60000
        },
    )

    assert not delayed.promote_due_job(job.id)

    assert scheduler.run_once() == []

    assert delayed.get_delayed_count() == 1

    assert queue.claim_job(worker_id) is None


# --------------------------------------------------
# Test 2: Promote Eligible Job
# --------------------------------------------------

def test_promote_due_job(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    worker_id, job = create_scheduled_job(
        registry,
        queue,
    )

    make_job_due(redis_db, job.id)

    assert delayed.promote_due_job(job.id)

    assert delayed.get_delayed_count() == 0

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [str(job.id)]

    assert not delayed.promote_due_job(job.id)

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING

    assert stored_job.attempts == 1

    claimed_job = queue.claim_job(worker_id)

    assert claimed_job is not None

    assert claimed_job.id == job.id

    assert claimed_job.attempts == 2

    assert claimed_job.status == JobStatus.RUNNING


# --------------------------------------------------
# Test 3: Batch Scheduling and Timestamp Ordering
# --------------------------------------------------

def test_batch_scheduling(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    _, job_a = create_scheduled_job(
        registry,
        queue,
    )

    _, job_b = create_scheduled_job(
        registry,
        queue,
    )

    _, job_c = create_scheduled_job(
        registry,
        queue,
    )

    now_ms = redis_time_ms(redis_db)

    redis_db.zadd(
        DELAYED_QUEUE_KEY,
        {
            str(job_a.id): now_ms - 3000,
            str(job_b.id): now_ms - 2000,
            str(job_c.id): now_ms - 1000,
        },
    )

    scheduler = Scheduler(
        delayed_queue=delayed,
        interval_seconds=0.5,
        batch_size=2,
    )

    assert scheduler.run_once() == [
        job_a.id,
        job_b.id,
    ]

    assert delayed.get_delayed_count() == 1

    assert scheduler.run_once() == [
        job_c.id
    ]

    assert delayed.get_delayed_count() == 0

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [
        str(job_a.id),
        str(job_b.id),
        str(job_c.id),
    ]


# --------------------------------------------------
# Test 4: Concurrent Schedulers
# --------------------------------------------------

def test_concurrent_schedulers(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    worker_id, job = create_scheduled_job(
        registry,
        queue,
    )

    make_job_due(redis_db, job.id)

    barrier = Barrier(2)

    def promote_job():

        barrier.wait(timeout=5)

        return delayed.promote_due_job(job.id)

    with ThreadPoolExecutor(
        max_workers=2
    ) as executor:

        future_a = executor.submit(
            promote_job
        )

        future_b = executor.submit(
            promote_job
        )

        result_a = future_a.result(timeout=10)

        result_b = future_b.result(timeout=10)

    assert (
        int(result_a) + int(result_b)
    ) == 1

    assert delayed.get_delayed_count() == 0

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [str(job.id)]


# --------------------------------------------------
# Test 5: Corrupted Queue Entries
# --------------------------------------------------

def test_duplicate_queue_entry(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    worker_id, job = create_scheduled_job(
        registry,
        queue,
    )

    make_job_due(redis_db, job.id)

    # Intentionally corrupt the isolated test queue.

    redis_db.rpush(
        PENDING_QUEUE_KEY,
        str(job.id),
    )

    with pytest.raises(QueueDataError):

        delayed.promote_due_job(job.id)

    assert delayed.get_delayed_count() == 1

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 1


# --------------------------------------------------
# Test 6: TaskQueue Failure Integration
# --------------------------------------------------

def test_task_queue_delayed_failure(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    worker_id, job = create_scheduled_job(
        registry,
        queue,
    )

    assert job.status == JobStatus.PENDING

    assert job.attempts == 1

    assert delayed.get_retry_at_ms(
        job.id
    ) is not None

    assert delayed.get_delayed_count() == 1

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0


# --------------------------------------------------
# Test 7: Delayed Orphan Recovery Integration
# --------------------------------------------------

def test_delayed_orphan_recovery(redis_db):

    registry, queue, delayed, scheduler = (
        build_services(redis_db)
    )

    worker_id = uuid4()

    registry.register(worker_id)

    job = queue.enqueue(
        Job(
            type="add",
            data={"a": 10, "b": 20},
            max_attempts=3,
        )
    )

    claimed_job = queue.claim_job(
        worker_id
    )

    assert claimed_job is not None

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

    assert result.requeued == 1

    assert result.registration_removed

    assert delayed.get_delayed_count() == 1

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING

    assert stored_job.attempts == 1

    make_job_due(redis_db, job.id)

    assert scheduler.run_once() == [
        job.id
    ]

    replacement_worker = uuid4()

    registry.register(replacement_worker)

    replacement_job = queue.claim_job(
        replacement_worker
    )

    assert replacement_job is not None

    assert replacement_job.id == job.id

    assert replacement_job.attempts == 2