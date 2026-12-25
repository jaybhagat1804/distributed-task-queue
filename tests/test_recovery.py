from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from common.constants import (
    JobStatus,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)

from common.models import Job

from common.queue import (
    TaskQueue,
    QueueDataError,
)

from common.recovery import JobRecovery

from common.worker_registry import (
    WorkerRegistry,
    WorkerLeaseLostError,
)

from reaper.reaper import Reaper


# --------------------------------------------------
# Helper Functions
# --------------------------------------------------

def build_services(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    queue = TaskQueue(redis_db)

    recovery = JobRecovery(
        client=redis_db,
        worker_registry=registry,
    )

    return registry, queue, recovery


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

    assert claimed_job.status == JobStatus.RUNNING

    return worker_id, claimed_job


def expire_worker(redis_db, worker_id):

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )


# --------------------------------------------------
# Test 1: Recover an Orphaned Job
# --------------------------------------------------

def test_recover_orphaned_job(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    expire_worker(redis_db, worker_id)

    result = recovery.recover_worker(worker_id)

    assert result.requeued == 1

    assert result.failed == 0

    assert result.registration_removed

    recovered_job = queue.get_job(job.id)

    assert recovered_job.status == JobStatus.PENDING

    assert recovered_job.attempts == 1

    assert recovered_job.worker_id is None

    assert recovered_job.claim_token is None

    assert recovered_job.started_at is None

    assert recovered_job.completed_at is None

    assert recovered_job.error is not None

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [str(job.id)]

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert not redis_db.sismember(
        REGISTERED_WORKERS_KEY,
        str(worker_id),
    )


# --------------------------------------------------
# Test 2: Exhausted Retry Attempts
# --------------------------------------------------

def test_exhausted_attempts(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
        max_attempts=1,
    )

    expire_worker(redis_db, worker_id)

    result = recovery.recover_worker(worker_id)

    assert result.requeued == 0

    assert result.failed == 1

    assert result.registration_removed

    failed_job = queue.get_job(job.id)

    assert failed_job.status == JobStatus.FAILED

    assert failed_job.attempts == 1

    assert failed_job.max_attempts == 1

    assert failed_job.completed_at is not None

    assert failed_job.started_at == job.started_at

    assert failed_job.worker_id is None

    assert failed_job.claim_token is None

    assert failed_job.error is not None

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0


# --------------------------------------------------
# Test 3: Healthy Worker Must Not Be Recovered
# --------------------------------------------------

def test_healthy_worker_not_recovered(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    result = recovery.recover_worker(worker_id)

    assert result.requeued == 0

    assert result.failed == 0

    assert not result.registration_removed

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.RUNNING

    assert stored_job.worker_id == worker_id

    assert registry.is_alive(worker_id)


# --------------------------------------------------
# Test 4: Remove Dead Worker With No Running Jobs
# --------------------------------------------------

def test_dead_idle_worker_cleanup(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_id = uuid4()

    registry.register(worker_id)

    expire_worker(redis_db, worker_id)

    result = recovery.recover_worker(worker_id)

    assert result.requeued == 0

    assert result.failed == 0

    assert result.registration_removed

    assert worker_id not in (
        registry.list_registered_workers()
    )


# --------------------------------------------------
# Test 5: Other Workers' Jobs Remain Unaffected
# --------------------------------------------------

def test_other_workers_unaffected(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_a, job_a = create_claimed_job(
        registry,
        queue,
    )

    worker_b, job_b = create_claimed_job(
        registry,
        queue,
    )

    expire_worker(redis_db, worker_a)

    result = recovery.recover_worker(worker_a)

    assert result.requeued == 1

    stored_job_a = queue.get_job(job_a.id)

    stored_job_b = queue.get_job(job_b.id)

    assert stored_job_a.status == JobStatus.PENDING

    assert stored_job_b.status == JobStatus.RUNNING

    assert stored_job_b.worker_id == worker_b

    assert registry.is_alive(worker_b)


# --------------------------------------------------
# Test 6: Prevent Stale Worker Completion
# --------------------------------------------------

def test_stale_worker_cannot_complete(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    old_worker_id, original_job = create_claimed_job(
        registry,
        queue,
    )

    expire_worker(redis_db, old_worker_id)

    recovery.recover_worker(old_worker_id)

    new_worker_id = uuid4()

    registry.register(new_worker_id)

    recovered_job = queue.claim_job(new_worker_id)

    assert recovered_job is not None

    assert recovered_job.id == original_job.id

    assert recovered_job.attempts == 2

    assert (
        recovered_job.claim_token
        != original_job.claim_token
    )

    with pytest.raises(WorkerLeaseLostError):

        queue.complete_job(
            job_id=original_job.id,
            worker_id=old_worker_id,
            claim_token=original_job.claim_token,
            result=999,
        )

    stored_job = queue.get_job(original_job.id)

    assert stored_job.status == JobStatus.RUNNING

    assert stored_job.worker_id == new_worker_id

    completed_job = queue.complete_job(
        job_id=recovered_job.id,
        worker_id=new_worker_id,
        claim_token=recovered_job.claim_token,
        result=30,
    )

    assert completed_job.status == JobStatus.DONE

    assert completed_job.result == 30


# --------------------------------------------------
# Test 7: Concurrent Reapers
# --------------------------------------------------

def test_concurrent_reapers(redis_db):

    registry, queue, recovery_a = build_services(
        redis_db
    )

    recovery_b = JobRecovery(
        client=redis_db,
        worker_registry=registry,
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    expire_worker(redis_db, worker_id)

    barrier = Barrier(2)

    def execute_recovery(recovery):

        barrier.wait(timeout=5)

        return recovery.recover_worker(
            worker_id
        )

    with ThreadPoolExecutor(
        max_workers=2
    ) as executor:

        future_a = executor.submit(
            execute_recovery,
            recovery_a,
        )

        future_b = executor.submit(
            execute_recovery,
            recovery_b,
        )

        result_a = future_a.result(timeout=10)

        result_b = future_b.result(timeout=10)

    assert (
        result_a.requeued
        + result_b.requeued
    ) == 1

    assert (
        result_a.failed
        + result_b.failed
    ) == 0

    assert (
        int(result_a.registration_removed)
        + int(result_b.registration_removed)
    ) == 1

    pending_jobs = redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    )

    assert pending_jobs == [
        str(job.id)
    ]

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING

    assert stored_job.attempts == 1


# --------------------------------------------------
# Test 8: Reaper and Recovery Integration
# --------------------------------------------------

def test_reaper_recovers_job(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    expire_worker(redis_db, worker_id)

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
        recovery=recovery,
    )

    detected_workers = reaper.run_once()

    assert detected_workers == [worker_id]

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING

    assert stored_job.attempts == 1

    assert worker_id not in (
        registry.list_registered_workers()
    )

    assert reaper.run_once() == []


# --------------------------------------------------
# Test 9: Corrupted Processing Queue
# --------------------------------------------------

def test_corrupted_processing_queue(redis_db):

    registry, queue, recovery = build_services(
        redis_db
    )

    worker_id, job = create_claimed_job(
        registry,
        queue,
    )

    # Intentionally introduce a duplicate entry
    # in the isolated test Redis instance.

    redis_db.rpush(
        PROCESSING_QUEUE_KEY,
        str(job.id),
    )

    expire_worker(redis_db, worker_id)

    with pytest.raises(QueueDataError):

        recovery.recover_worker(worker_id)

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.RUNNING

    assert stored_job.worker_id == worker_id

    # Registration must remain if recovery fails.

    assert worker_id in (
        registry.list_registered_workers()
    )

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0