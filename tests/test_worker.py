from unittest.mock import Mock
from uuid import UUID

import pytest
from pydantic import ValidationError

from common.config import Settings
from common.queue import TaskQueue

from worker.tasks import build_task_registry
from worker.worker import Worker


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

    worker.queue.claim_job.assert_not_called()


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