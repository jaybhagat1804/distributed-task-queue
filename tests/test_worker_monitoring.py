from datetime import datetime, timedelta
from uuid import uuid4

from common.constants import (
    JobStatus,
    worker_heartbeat_key,
)
from common.models import Job
from common.queue import TaskQueue
from common.worker_registry import WorkerRegistry


def register_worker(redis_db):

    worker_id = uuid4()

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    registry.register(
        worker_id
    )

    return worker_id


def assign_job(
    redis_db,
    worker_id,
):

    queue = TaskQueue(
        redis_db
    )

    submitted_job = queue.enqueue(
        Job(
            type="add",
            data={
                "a": 10,
                "b": 20,
            },
            max_attempts=3,
        )
    )

    claimed_job = queue.claim_job(
        worker_id
    )

    assert claimed_job is not None

    assert claimed_job.id == submitted_job.id

    assert claimed_job.status == JobStatus.RUNNING

    assert claimed_job.worker_id == worker_id

    return claimed_job


def test_monitoring_no_registered_workers(
    client,
):

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["worker_counts"] == {
        "registered": 0,
        "active": 0,
        "expired": 0,
        "busy": 0,
        "idle": 0,
        "assigned_jobs": 0,
    }

    assert body["workers"] == []

    captured_at = datetime.fromisoformat(
        body["captured_at"]
    )

    assert captured_at.utcoffset() == timedelta(0)


def test_monitoring_active_idle_worker(
    client,
    redis_db,
):

    worker_id = register_worker(
        redis_db
    )

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["worker_counts"] == {
        "registered": 1,
        "active": 1,
        "expired": 0,
        "busy": 0,
        "idle": 1,
        "assigned_jobs": 0,
    }

    assert len(body["workers"]) == 1

    worker = body["workers"][0]

    assert worker["worker_id"] == str(
        worker_id
    )

    assert worker["status"] == "ALIVE"

    assert (
        0
        <= worker["heartbeat_ttl_ms"]
        <= 60000
    )

    assert worker["running_job_ids"] == []


def test_monitoring_active_busy_worker(
    client,
    redis_db,
):

    worker_id = register_worker(
        redis_db
    )

    claimed_job = assign_job(
        redis_db,
        worker_id,
    )

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["worker_counts"] == {
        "registered": 1,
        "active": 1,
        "expired": 0,
        "busy": 1,
        "idle": 0,
        "assigned_jobs": 1,
    }

    assert len(body["workers"]) == 1

    worker = body["workers"][0]

    assert worker["worker_id"] == str(
        worker_id
    )

    assert worker["status"] == "ALIVE"

    assert worker["running_job_ids"] == [
        str(claimed_job.id)
    ]


def test_monitoring_expired_worker(
    client,
    redis_db,
):

    worker_id = register_worker(
        redis_db
    )

    claimed_job = assign_job(
        redis_db,
        worker_id,
    )

    # Simulate heartbeat expiration without waiting
    # for the actual TTL to expire.

    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["worker_counts"] == {
        "registered": 1,
        "active": 0,
        "expired": 1,
        "busy": 0,
        "idle": 0,
        "assigned_jobs": 1,
    }

    assert len(body["workers"]) == 1

    worker = body["workers"][0]

    assert worker["worker_id"] == str(
        worker_id
    )

    assert worker["status"] == "EXPIRED"

    assert worker["heartbeat_ttl_ms"] is None

    assert worker["running_job_ids"] == [
        str(claimed_job.id)
    ]

    # The monitoring endpoint must not recover the job.

    queue = TaskQueue(
        redis_db
    )

    unchanged_job = queue.get_job(
        claimed_job.id
    )

    assert unchanged_job is not None

    assert unchanged_job.status == JobStatus.RUNNING

    assert unchanged_job.worker_id == worker_id


def test_monitoring_multiple_workers(
    client,
    redis_db,
):

    busy_worker_id = register_worker(
        redis_db
    )

    idle_worker_id = register_worker(
        redis_db
    )

    expired_worker_id = register_worker(
        redis_db
    )

    busy_job = assign_job(
        redis_db,
        busy_worker_id,
    )

    expired_job = assign_job(
        redis_db,
        expired_worker_id,
    )

    redis_db.delete(
        worker_heartbeat_key(
            expired_worker_id
        )
    )

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["worker_counts"] == {
        "registered": 3,
        "active": 2,
        "expired": 1,
        "busy": 1,
        "idle": 1,
        "assigned_jobs": 2,
    }

    workers = {
        worker["worker_id"]: worker
        for worker in body["workers"]
    }

    busy_worker = workers[
        str(busy_worker_id)
    ]

    idle_worker = workers[
        str(idle_worker_id)
    ]

    expired_worker = workers[
        str(expired_worker_id)
    ]

    assert busy_worker["status"] == "ALIVE"

    assert busy_worker["running_job_ids"] == [
        str(busy_job.id)
    ]

    assert idle_worker["status"] == "ALIVE"

    assert idle_worker["running_job_ids"] == []

    assert expired_worker["status"] == "EXPIRED"

    assert expired_worker["heartbeat_ttl_ms"] is None

    assert expired_worker["running_job_ids"] == [
        str(expired_job.id)
    ]


def test_monitoring_unregistered_worker(
    client,
    redis_db,
):

    worker_id = register_worker(
        redis_db
    )

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    registry.unregister(
        worker_id
    )

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 200

    body = response.json()

    assert body["worker_counts"] == {
        "registered": 0,
        "active": 0,
        "expired": 0,
        "busy": 0,
        "idle": 0,
        "assigned_jobs": 0,
    }

    assert body["workers"] == []


def test_monitoring_invalid_heartbeat_ttl(
    client,
    redis_db,
):

    worker_id = register_worker(
        redis_db
    )

    # Remove the expiration from the heartbeat key.
    # A valid worker lease must always have a TTL.

    assert redis_db.persist(
        worker_heartbeat_key(worker_id)
    )

    response = client.get(
        "/monitoring/workers"
    )

    assert response.status_code == 500