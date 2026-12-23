from unittest.mock import Mock
from uuid import UUID

import pytest
from pydantic import ValidationError

from common.config import Settings
from common.queue import TaskQueue

from worker.tasks import build_task_registry
from worker.worker import Worker

from datetime import datetime, timezone
from uuid import uuid4

from redis.exceptions import TimeoutError as RedisTimeoutError

from common.constants import JobStatus
from common.models import Job

from common.queue import (
    ClaimContentionError,
    QueueDataError,
)


# --------------------------------------------------
# Worker Fixture
# --------------------------------------------------

@pytest.fixture
def worker():

    queue = Mock(spec=TaskQueue)

    registry = build_task_registry()

    settings = Settings(
        worker_poll_interval_seconds=0.25,
    )

    return Worker(
        queue=queue,
        registry=registry,
        settings=settings,
    )


# --------------------------------------------------
# Test 1: Worker Initialization
# --------------------------------------------------

def test_worker_initialization(worker):

    assert isinstance(
        worker.worker_id,
        UUID,
    )

    assert worker.worker_id.version == 4

    assert not worker.stop_requested

    assert (
        worker.settings.worker_poll_interval_seconds
        == 0.25
    )


# --------------------------------------------------
# Test 2: Unique Worker IDs
# --------------------------------------------------

def test_unique_worker_ids(worker):

    second_worker = Worker(
        queue=Mock(spec=TaskQueue),
        registry=build_task_registry(),
        settings=worker.settings,
    )

    assert (
        worker.worker_id
        != second_worker.worker_id
    )


# --------------------------------------------------
# Test 3: Worker Task Registry
# --------------------------------------------------

def test_worker_task_registry(worker):

    assert worker.registry.supported_types() == [
        "add",
        "echo",
        "fail",
        "multiply",
        "sleep",
    ]


# --------------------------------------------------
# Test 4: Request Graceful Shutdown
# --------------------------------------------------

def test_request_stop(worker):

    assert not worker.stop_requested

    worker.request_stop()

    assert worker.stop_requested

    # Repeated shutdown requests
    worker.request_stop()

    assert worker.stop_requested


# --------------------------------------------------
# Test 5: Worker Idle Loop
# --------------------------------------------------

def test_worker_idle_loop(worker, monkeypatch):

    sleep_calls = []

    worker.queue.claim_job.return_value = None

    def fake_sleep(seconds):

        sleep_calls.append(seconds)

        worker.request_stop()

    monkeypatch.setattr(
        "worker.worker.time.sleep",
        fake_sleep,
    )

    worker.run()

    assert sleep_calls == [0.25]

    assert worker.stop_requested

    worker.queue.claim_job.assert_called_once_with(
        worker.worker_id
    )


# --------------------------------------------------
# Test 6: Stop Before Worker Execution
# --------------------------------------------------

def test_stop_before_run(worker, monkeypatch):

    fake_sleep = Mock()

    monkeypatch.setattr(
        "worker.worker.time.sleep",
        fake_sleep,
    )

    worker.request_stop()

    worker.run()

    fake_sleep.assert_not_called()

    worker.queue.claim_job.assert_not_called()


# --------------------------------------------------
# Test 7: Invalid Worker Configuration
# --------------------------------------------------

@pytest.mark.parametrize(
    "interval",
    [
        0,
        -1,
        61,
        float("nan"),
        float("inf"),
    ],
)
def test_invalid_worker_poll_interval(interval):

    with pytest.raises(ValidationError):

        Settings(
            worker_poll_interval_seconds=interval,
        )

# --------------------------------------------------
# Helper Function: Create a Claimed Job
# --------------------------------------------------

def make_claimed_job(
    worker,
    task_type="add",
    data=None,
    attempts=1,
):

    now = datetime.now(timezone.utc)

    if data is None:

        data = {
            "a": 10,
            "b": 20,
        }

    return Job(
        type=task_type,
        data=data,
        status=JobStatus.RUNNING,
        attempts=attempts,
        max_attempts=3,
        worker_id=worker.worker_id,
        claim_token=uuid4(),
        created_at=now,
        started_at=now,
    )


# --------------------------------------------------
# Test 8: Empty Queue
# --------------------------------------------------

def test_run_once_empty_queue(worker):

    worker.queue.claim_job.return_value = None

    result = worker.run_once()

    assert result is False

    worker.queue.claim_job.assert_called_once_with(
        worker.worker_id
    )

    worker.queue.complete_job.assert_not_called()

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 9: Successful Job Execution
# --------------------------------------------------

def test_successful_job_execution(worker):

    job = make_claimed_job(worker)

    worker.queue.claim_job.return_value = job

    result = worker.run_once()

    assert result is True

    worker.queue.complete_job.assert_called_once_with(
        job_id=job.id,
        worker_id=worker.worker_id,
        claim_token=job.claim_token,
        result=30,
    )

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 10: Retry After Task Failure
# --------------------------------------------------

def test_retry_after_task_failure(worker):

    job = make_claimed_job(
        worker,
        task_type="fail",
        data={},
    )

    worker.queue.claim_job.return_value = job

    worker.queue.fail_job.return_value = Mock(
        status=JobStatus.PENDING,
        attempts=1,
        max_attempts=3,
    )

    result = worker.run_once()

    assert result is True

    worker.queue.fail_job.assert_called_once_with(
        job_id=job.id,
        worker_id=worker.worker_id,
        claim_token=job.claim_token,
        error="Intentional task execution failure.",
    )

    worker.queue.complete_job.assert_not_called()


# --------------------------------------------------
# Test 11: Permanent Job Failure
# --------------------------------------------------

def test_permanent_job_failure(worker):

    job = make_claimed_job(
        worker,
        task_type="fail",
        data={},
        attempts=3,
    )

    worker.queue.claim_job.return_value = job

    worker.queue.fail_job.return_value = Mock(
        status=JobStatus.FAILED,
        attempts=3,
        max_attempts=3,
    )

    result = worker.run_once()

    assert result is True

    worker.queue.fail_job.assert_called_once_with(
        job_id=job.id,
        worker_id=worker.worker_id,
        claim_token=job.claim_token,
        error="Intentional task execution failure.",
    )

    worker.queue.complete_job.assert_not_called()


# --------------------------------------------------
# Test 12: Unknown Task Execution
# --------------------------------------------------

def test_unknown_task_execution(worker):

    job = make_claimed_job(
        worker,
        task_type="unknown_task",
        data={},
    )

    worker.queue.claim_job.return_value = job

    worker.queue.fail_job.return_value = Mock(
        status=JobStatus.PENDING,
        attempts=1,
        max_attempts=3,
    )

    assert worker.run_once() is True

    worker.queue.fail_job.assert_called_once_with(
        job_id=job.id,
        worker_id=worker.worker_id,
        claim_token=job.claim_token,
        error="Unknown task type: unknown_task",
    )

    worker.queue.complete_job.assert_not_called()


# --------------------------------------------------
# Test 13: Invalid Task Payload
# --------------------------------------------------

def test_invalid_task_payload(worker):

    job = make_claimed_job(
        worker,
        task_type="add",
        data={"a": 10},
    )

    worker.queue.claim_job.return_value = job

    worker.queue.fail_job.return_value = Mock(
        status=JobStatus.PENDING,
        attempts=1,
        max_attempts=3,
    )

    assert worker.run_once() is True

    worker.queue.fail_job.assert_called_once_with(
        job_id=job.id,
        worker_id=worker.worker_id,
        claim_token=job.claim_token,
        error="Invalid input for task 'add'.",
    )

    worker.queue.complete_job.assert_not_called()


# --------------------------------------------------
# Test 14: Queue Contention
# --------------------------------------------------

def test_queue_contention(worker):

    worker.queue.claim_job.side_effect = (
        ClaimContentionError(
            "Simulated queue contention."
        )
    )

    assert worker.run_once() is False

    worker.queue.complete_job.assert_not_called()

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 15: Invalid Job Ownership
# --------------------------------------------------

def test_invalid_job_ownership(worker):

    job = make_claimed_job(worker)

    job = job.model_copy(
        update={"worker_id": uuid4()}
    )

    worker.queue.claim_job.return_value = job

    with pytest.raises(QueueDataError):

        worker.run_once()

    worker.queue.complete_job.assert_not_called()

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 16: Missing Claim Token
# --------------------------------------------------

def test_missing_claim_token(worker):

    job = make_claimed_job(worker)

    job = job.model_copy(
        update={"claim_token": None}
    )

    worker.queue.claim_job.return_value = job

    with pytest.raises(QueueDataError):

        worker.run_once()

    worker.queue.complete_job.assert_not_called()

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 17: Redis Timeout During Claim
# --------------------------------------------------

def test_claim_timeout(worker):

    worker.queue.claim_job.side_effect = (
        RedisTimeoutError(
            "Simulated claim timeout."
        )
    )

    with pytest.raises(RedisTimeoutError):

        worker.run()

    worker.queue.claim_job.assert_called_once()

    worker.queue.complete_job.assert_not_called()

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 18: Redis Timeout During Completion
# --------------------------------------------------

def test_completion_timeout(worker):

    job = make_claimed_job(worker)

    worker.queue.claim_job.return_value = job

    worker.queue.complete_job.side_effect = (
        RedisTimeoutError(
            "Simulated completion timeout."
        )
    )

    with pytest.raises(RedisTimeoutError):

        worker.run()

    worker.queue.claim_job.assert_called_once()

    worker.queue.complete_job.assert_called_once()

    worker.queue.fail_job.assert_not_called()


# --------------------------------------------------
# Test 19: Redis Timeout During Failure Handling
# --------------------------------------------------

def test_failure_update_timeout(worker):

    job = make_claimed_job(
        worker,
        task_type="fail",
        data={},
    )

    worker.queue.claim_job.return_value = job

    worker.queue.fail_job.side_effect = (
        RedisTimeoutError(
            "Simulated failure update timeout."
        )
    )

    with pytest.raises(RedisTimeoutError):

        worker.run()

    worker.queue.claim_job.assert_called_once()

    worker.queue.fail_job.assert_called_once()

    worker.queue.complete_job.assert_not_called()


# --------------------------------------------------
# Test 20: Graceful Shutdown During Claim
# --------------------------------------------------

def test_shutdown_during_claim(worker):

    job = make_claimed_job(worker)

    def claim_and_request_stop(worker_id):

        worker.request_stop()

        return job

    worker.queue.claim_job.side_effect = (
        claim_and_request_stop
    )

    worker.run()

    assert worker.stop_requested

    worker.queue.claim_job.assert_called_once_with(
        worker.worker_id
    )

    worker.queue.complete_job.assert_called_once_with(
        job_id=job.id,
        worker_id=worker.worker_id,
        claim_token=job.claim_token,
        result=30,
    )


# --------------------------------------------------
# Test 21: No Job Claim After Shutdown Request
# --------------------------------------------------

def test_run_once_after_shutdown(worker):

    worker.request_stop()

    assert worker.run_once() is False

    worker.queue.claim_job.assert_not_called()