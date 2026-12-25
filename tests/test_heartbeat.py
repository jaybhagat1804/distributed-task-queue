import threading
import time
from unittest.mock import Mock
from uuid import uuid4

import pytest

from common.constants import (
    JobStatus,
    worker_heartbeat_key,
)
from common.models import Job
from common.queue import TaskQueue
from common.worker_registry import (
    WorkerRegistry,
    WorkerLeaseLostError,
)

from worker.heartbeat import HeartbeatManager


def test_heartbeat_refreshes_periodically(redis_db):
    worker_id = uuid4()

    registry = WorkerRegistry(
        redis_db,
        ttl_seconds=3,
    )

    registry.register(worker_id)

    heartbeat = HeartbeatManager(
        registry=registry,
        worker_id=worker_id,
        interval_seconds=1,
    )

    heartbeat.start()

    try:
        time.sleep(4)

        assert registry.is_alive(worker_id)
        assert not heartbeat.lease_lost

        assert registry.get_heartbeat_ttl(
            worker_id
        ) > 0

    finally:
        heartbeat.stop()


@pytest.mark.parametrize(
    "refresh_error",
    [False, True],
)
def test_heartbeat_detects_lease_loss(refresh_error):
    worker_id = uuid4()

    registry = Mock(spec=WorkerRegistry)

    if refresh_error:
        registry.refresh_heartbeat.side_effect = (
            RuntimeError("Simulated connection failure")
        )
    else:
        registry.refresh_heartbeat.return_value = False

    heartbeat = HeartbeatManager(
        registry=registry,
        worker_id=worker_id,
        interval_seconds=1,
    )

    heartbeat.start()

    try:
        deadline = time.monotonic() + 5

        while (
            not heartbeat.lease_lost
            and time.monotonic() < deadline
        ):
            time.sleep(0.05)

        assert heartbeat.lease_lost

    finally:
        heartbeat.stop()

    registry.refresh_heartbeat.assert_called_once_with(
        worker_id
    )


def test_heartbeat_stops_refreshing():
    worker_id = uuid4()

    registry = Mock(spec=WorkerRegistry)

    refresh_called = threading.Event()

    def refresh(_worker_id):
        refresh_called.set()
        return True

    registry.refresh_heartbeat.side_effect = refresh

    heartbeat = HeartbeatManager(
        registry=registry,
        worker_id=worker_id,
        interval_seconds=1,
    )

    heartbeat.start()

    try:
        assert refresh_called.wait(timeout=5)

    finally:
        heartbeat.stop()

    previous_count = (
        registry.refresh_heartbeat.call_count
    )

    time.sleep(1.2)

    assert (
        registry.refresh_heartbeat.call_count
        == previous_count
    )

    assert not heartbeat.lease_lost


def test_unregistered_worker_cannot_claim_job(redis_db):
    queue = TaskQueue(redis_db)

    job = queue.enqueue(
        Job(
            type="add",
            data={"a": 10, "b": 20},
            max_attempts=3,
        )
    )

    with pytest.raises(WorkerLeaseLostError):
        queue.claim_job(uuid4())

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING
    assert stored_job.attempts == 0


def test_expired_worker_cannot_claim_job(redis_db):
    queue = TaskQueue(redis_db)

    registry = WorkerRegistry(
        redis_db,
        ttl_seconds=10,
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

    # Simulate heartbeat expiration in isolated test Redis.
    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    with pytest.raises(WorkerLeaseLostError):
        queue.claim_job(worker_id)

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.PENDING
    assert stored_job.attempts == 0


@pytest.mark.parametrize(
    "operation",
    ["complete", "fail"],
)
def test_expired_worker_cannot_finalize_job(
    redis_db,
    operation,
):
    queue = TaskQueue(redis_db)

    registry = WorkerRegistry(
        redis_db,
        ttl_seconds=10,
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

    claimed_job = queue.claim_job(worker_id)

    assert claimed_job is not None
    assert claimed_job.status == JobStatus.RUNNING

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    with pytest.raises(WorkerLeaseLostError):
        if operation == "complete":
            queue.complete_job(
                job_id=job.id,
                worker_id=worker_id,
                claim_token=claimed_job.claim_token,
                result=30,
            )

        else:
            queue.fail_job(
                job_id=job.id,
                worker_id=worker_id,
                claim_token=claimed_job.claim_token,
                error="Simulated task failure",
            )

    stored_job = queue.get_job(job.id)

    assert stored_job.status == JobStatus.RUNNING
    assert stored_job.worker_id == worker_id

    assert (
        stored_job.claim_token
        == claimed_job.claim_token
    )

    assert stored_job.attempts == 1