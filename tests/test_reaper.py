import logging
import time

from uuid import uuid4

import pytest

from common.constants import (
    JobStatus,
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)

from common.models import Job
from common.queue import TaskQueue

from common.worker_registry import (
    WorkerRegistry,
    WorkerRegistryDataError,
)

from reaper.reaper import Reaper

# --------------------------------------------------
# Test 1: Healthy and Unknown Workers
# --------------------------------------------------

def test_healthy_worker_is_not_dead(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=10,
    )

    worker_id = uuid4()

    registry.register(worker_id)

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    assert registry.is_alive(worker_id)

    assert not registry.is_registered_and_dead(
        worker_id
    )

    assert not registry.is_registered_and_dead(
        uuid4()
    )

    assert reaper.run_once() == []

# --------------------------------------------------
# Test 2: Detect Expired Worker Without Recovering Job
# --------------------------------------------------

def test_expired_worker_detected(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=10,
    )

    queue = TaskQueue(redis_db)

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

    # Simulate heartbeat expiration.
    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    dead_workers = reaper.run_once()

    assert dead_workers == [worker_id]

    assert redis_db.sismember(
        REGISTERED_WORKERS_KEY,
        str(worker_id),
    )

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.RUNNING

    assert stored_job.worker_id == worker_id

    assert stored_job.attempts == 1

# --------------------------------------------------
# Test 3: Multiple Workers
# --------------------------------------------------

def test_multiple_workers(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=10,
    )

    healthy_worker_1 = uuid4()
    healthy_worker_2 = uuid4()

    dead_worker_1 = uuid4()
    dead_worker_2 = uuid4()

    for worker_id in (
        healthy_worker_1,
        healthy_worker_2,
        dead_worker_1,
        dead_worker_2,
    ):

        registry.register(worker_id)

    redis_db.delete(
        worker_heartbeat_key(dead_worker_1),
        worker_heartbeat_key(dead_worker_2),
    )

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    dead_workers = reaper.run_once()

    assert set(dead_workers) == {
        dead_worker_1,
        dead_worker_2,
    }

    assert len(dead_workers) == 2

# --------------------------------------------------
# Test 4: Gracefully Deregistered Worker
# --------------------------------------------------

def test_gracefully_deregistered_worker(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=10,
    )

    worker_id = uuid4()

    registry.register(worker_id)

    assert registry.unregister(worker_id)

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    assert not registry.is_registered_and_dead(
        worker_id
    )

    assert reaper.run_once() == []

# --------------------------------------------------
# Test 5: Prevent Duplicate Warning Logs
# --------------------------------------------------

def test_dead_worker_logged_only_once(
    redis_db,
    caplog,
):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=10,
    )

    worker_id = uuid4()

    registry.register(worker_id)

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    with caplog.at_level(
        logging.WARNING,
        logger="reaper.reaper",
    ):

        first_scan = reaper.run_once()

        second_scan = reaper.run_once()

        third_scan = reaper.run_once()

    assert first_scan == [worker_id]

    assert second_scan == [worker_id]

    assert third_scan == [worker_id]

    detection_logs = [

        record

        for record in caplog.records

        if (
            "Dead worker detected:"
            in record.getMessage()

            and str(worker_id)
            in record.getMessage()
        )
    ]

    assert len(detection_logs) == 1

# --------------------------------------------------
# Test 6: Corrupted Heartbeat Data
# --------------------------------------------------

def test_corrupted_heartbeat(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=10,
    )

    worker_id = uuid4()

    registry.register(worker_id)

    redis_db.set(
        worker_heartbeat_key(worker_id),
        "invalid-heartbeat-value",
        ex=10,
    )

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    with pytest.raises(
        WorkerRegistryDataError
    ):

        reaper.run_once()

# --------------------------------------------------
# Test 7: Actual Redis Heartbeat Expiration
# --------------------------------------------------

def test_actual_heartbeat_expiration(redis_db):

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=1,
    )

    worker_id = uuid4()

    registry.register(worker_id)

    reaper = Reaper(
        worker_registry=registry,
        interval_seconds=2,
    )

    deadline = time.monotonic() + 5

    while (
        registry.is_alive(worker_id)
        and time.monotonic() < deadline
    ):

        time.sleep(0.05)

    assert not registry.is_alive(worker_id)

    assert registry.get_heartbeat_ttl(
        worker_id
    ) == -2

    assert reaper.run_once() == [
        worker_id
    ]