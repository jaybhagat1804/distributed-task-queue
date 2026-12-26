import os
import re
import signal
import subprocess
import sys
import time

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pytest

from common.constants import (
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    JOBS_INDEX_KEY,
)

pytestmark = pytest.mark.usefixtures(
    "scheduler_process"
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

EXECUTION_PATTERN = re.compile(
    r"Worker ([0-9a-f-]{36}) executing job ([0-9a-f-]{36})"
)


# --------------------------------------------------
# Running Worker Representation
# --------------------------------------------------

@dataclass
class RunningWorker:

    process: subprocess.Popen

    log_path: Path

    def logs(self) -> str:

        return self.log_path.read_text(
            encoding="utf-8",
            errors="replace",
        )

    def stop(
        self,
        shutdown_signal=signal.SIGTERM,
    ) -> int:

        if self.process.poll() is None:

            self.process.send_signal(shutdown_signal)

        return self.process.wait(timeout=15)


# --------------------------------------------------
# Worker Subprocess Fixture
# --------------------------------------------------

@pytest.fixture
def worker_factory(client, redis_url, tmp_path):

    workers = []

    def start_worker() -> RunningWorker:

        worker_number = len(workers) + 1

        log_path = (
            tmp_path / f"worker-{worker_number}.log"
        )

        environment = os.environ.copy()

        environment["DTQ_REDIS_URL"] = redis_url

        environment["DTQ_MAX_ATTEMPTS"] = "3"

        environment["DTQ_WORKER_POLL_INTERVAL_SECONDS"] = "0.05"

        with log_path.open("w") as log_file:

            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "worker.main",
                ],
                cwd=PROJECT_ROOT,
                env=environment,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )

        worker = RunningWorker(
            process=process,
            log_path=log_path,
        )

        workers.append(worker)

        # Wait for worker initialization
        deadline = time.monotonic() + 10

        while time.monotonic() < deadline:

            if process.poll() is not None:

                pytest.fail(
                    "Worker exited during initialization.\n"
                    + worker.logs()
                )

            if (
                "Worker ready to process jobs."
                in worker.logs()
            ):

                return worker

            time.sleep(0.05)

        pytest.fail(
            "Worker initialization timed out.\n"
            + worker.logs()
        )

    try:

        yield start_worker

    finally:

        # Request shutdown for all remaining workers
        for worker in workers:

            if worker.process.poll() is None:

                worker.process.terminate()

        # Wait for every worker to exit
        for worker in workers:

            try:

                worker.process.wait(timeout=15)

            except subprocess.TimeoutExpired:

                worker.process.kill()

                worker.process.wait()


# --------------------------------------------------
# Helper: Submit Job
# --------------------------------------------------

def submit_job(
    client,
    task_type,
    data,
) -> dict:

    response = client.post(
        "/jobs",
        json={
            "type": task_type,
            "data": data,
        },
    )

    assert response.status_code == 202, response.text

    return response.json()


# --------------------------------------------------
# Helper: Retrieve Job
# --------------------------------------------------

def get_job(client, job_id) -> dict:

    response = client.get(
        f"/jobs/{job_id}"
    )

    assert response.status_code == 200, response.text

    return response.json()


# --------------------------------------------------
# Helper: Wait for Job Status
# --------------------------------------------------

def wait_for_job_status(
    client,
    job_id,
    expected_status,
    timeout=15,
) -> dict:

    deadline = time.monotonic() + timeout

    last_job = None

    while time.monotonic() < deadline:

        last_job = get_job(
            client,
            job_id,
        )

        if last_job["status"] == expected_status:

            return last_job

        if last_job["status"] in ("DONE", "FAILED"):

            pytest.fail(
                f"Job reached unexpected terminal state: {last_job}"
            )

        time.sleep(0.05)

    pytest.fail(
        f"Job {job_id} did not reach "
        f"{expected_status}. Last state: {last_job}"
    )


# --------------------------------------------------
# Helper: Verify Empty Active Queues
# --------------------------------------------------

def assert_queues_empty(redis_db):

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0


# --------------------------------------------------
# Helper: Verify Graceful Worker Shutdown
# --------------------------------------------------

def assert_graceful_shutdown(worker):

    assert worker.process.returncode == 0

    logs = worker.logs()

    assert "Redis connection closed." in logs

    assert "Worker process exited gracefully." in logs


# --------------------------------------------------
# Test 1: End-to-End Successful Job Execution
# --------------------------------------------------

def test_successful_job_execution(
    client,
    redis_db,
    worker_factory,
):

    job = submit_job(
        client,
        "add",
        {
            "a": 10,
            "b": 20,
        },
    )

    assert job["status"] == "PENDING"

    assert job["attempts"] == 0

    worker = worker_factory()

    completed_job = wait_for_job_status(
        client,
        job["id"],
        "DONE",
    )

    assert completed_job["result"] == 30

    assert completed_job["attempts"] == 1

    assert completed_job["started_at"] is not None

    assert completed_job["completed_at"] is not None

    assert_queues_empty(redis_db)

    assert redis_db.scard(
        JOBS_INDEX_KEY
    ) == 1

    assert worker.stop() == 0

    assert_graceful_shutdown(worker)


# --------------------------------------------------
# Test 2: Automatic Retries
# --------------------------------------------------

@pytest.mark.parametrize(
    "task_type, data",
    [
        ("fail", {}),

        ("unknown_task", {}),

        ("add", {"a": 10}),
    ],
)
def test_failed_job_retries(
    client,
    redis_db,
    worker_factory,
    task_type,
    data,
):

    worker = worker_factory()

    job = submit_job(
        client,
        task_type,
        data,
    )

    failed_job = wait_for_job_status(
        client,
        job["id"],
        "FAILED",
    )

    assert failed_job["attempts"] == 3

    assert failed_job["max_attempts"] == 3

    assert failed_job["result"] is None

    assert failed_job["completed_at"] is not None

    assert_queues_empty(redis_db)

    assert worker.stop() == 0

    logs = worker.logs()

    execution_count = logs.count(
        f"executing job {job['id']}"
    )

    assert execution_count == 3

    assert_graceful_shutdown(worker)


# --------------------------------------------------
# Test 3: Multiple Concurrent Workers
# --------------------------------------------------

def test_concurrent_worker_execution(
    client,
    redis_db,
    worker_factory,
):

    workers = [
        worker_factory()
        for _ in range(3)
    ]

    # Verify independent worker processes
    process_ids = {
        worker.process.pid
        for worker in workers
    }

    assert len(process_ids) == 3

    # Submit six independent sleep jobs
    submitted_jobs = [
        submit_job(
            client,
            "sleep",
            {"seconds": 2},
        )
        for _ in range(6)
    ]

    job_ids = {
        job["id"]
        for job in submitted_jobs
    }

    assert len(job_ids) == 6

    completed_jobs = []

    for job in submitted_jobs:

        completed_job = wait_for_job_status(
            client,
            job["id"],
            "DONE",
        )

        assert completed_job["result"] == {
            "slept_seconds": 2.0
        }

        assert completed_job["attempts"] == 1

        completed_jobs.append(completed_job)

    # Verify overlapping execution periods
    intervals = []

    for job in completed_jobs:

        started_at = datetime.fromisoformat(
            job["started_at"].replace("Z", "+00:00")
        )

        completed_at = datetime.fromisoformat(
            job["completed_at"].replace("Z", "+00:00")
        )

        intervals.append(
            (started_at, completed_at)
        )

    peak_concurrency = max(
        sum(
            start <= reference_start < end
            for start, end in intervals
        )
        for reference_start, _ in intervals
    )

    assert peak_concurrency == 3

    # Stop workers before inspecting final logs
    for worker in workers:

        assert worker.stop() == 0

        assert_graceful_shutdown(worker)

    # Verify execution count and worker distribution
    execution_counts = Counter()

    worker_counts = Counter()

    for worker in workers:

        for match in EXECUTION_PATTERN.finditer(
            worker.logs()
        ):

            worker_id = match.group(1)

            job_id = match.group(2)

            if job_id in job_ids:

                execution_counts[job_id] += 1

                worker_counts[worker_id] += 1

    assert len(worker_counts) == 3

    for job_id in job_ids:

        assert execution_counts[job_id] == 1

    assert_queues_empty(redis_db)

    assert redis_db.scard(
        JOBS_INDEX_KEY
    ) == 6

    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json() == {
        "pending": 0,
        "running": 0,
        "done": 6,
        "failed": 0,
        "total": 6,
    }


# --------------------------------------------------
# Test 4: Graceful Shutdown While Idle
# --------------------------------------------------

@pytest.mark.parametrize(
    "shutdown_signal",
    [
        signal.SIGINT,
        signal.SIGTERM,
    ],
)
def test_idle_worker_shutdown(
    client,
    redis_db,
    worker_factory,
    shutdown_signal,
):

    worker = worker_factory()

    assert worker.process.poll() is None

    exit_code = worker.stop(
        shutdown_signal
    )

    assert exit_code == 0

    assert_graceful_shutdown(worker)

    assert_queues_empty(redis_db)

    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json()["total"] == 0


# --------------------------------------------------
# Test 5: Graceful Shutdown During Active Execution
# --------------------------------------------------

@pytest.mark.parametrize(
    "shutdown_signal",
    [
        signal.SIGINT,
        signal.SIGTERM,
    ],
)
def test_graceful_shutdown_during_execution(
    client,
    redis_db,
    worker_factory,
    shutdown_signal,
):

    worker = worker_factory()

    # Submit a long-running job
    first_job = submit_job(
        client,
        "sleep",
        {"seconds": 5},
    )

    running_job = wait_for_job_status(
        client,
        first_job["id"],
        "RUNNING",
    )

    assert running_job["attempts"] == 1

    # Submit a second job while the first is running
    second_job = submit_job(
        client,
        "add",
        {
            "a": 50,
            "b": 60,
        },
    )

    assert second_job["status"] == "PENDING"

    # Request worker shutdown
    worker.process.send_signal(
        shutdown_signal
    )

    # The current job must finish before exit
    exit_code = worker.process.wait(
        timeout=15
    )

    assert exit_code == 0

    assert_graceful_shutdown(worker)

    # Verify the first job completed
    completed_job = get_job(
        client,
        first_job["id"],
    )

    assert completed_job["status"] == "DONE"

    assert completed_job["result"] == {
        "slept_seconds": 5.0
    }

    assert completed_job["attempts"] == 1

    # Verify the second job was not claimed
    pending_job = get_job(
        client,
        second_job["id"],
    )

    assert pending_job["status"] == "PENDING"

    assert pending_job["attempts"] == 0

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 1

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert (
        f"executing job {second_job['id']}"
        not in worker.logs()
    )

    # Start a replacement worker
    replacement_worker = worker_factory()

    completed_second_job = wait_for_job_status(
        client,
        second_job["id"],
        "DONE",
    )

    assert completed_second_job["result"] == 110

    assert completed_second_job["attempts"] == 1

    assert_queues_empty(redis_db)

    assert replacement_worker.stop() == 0

    assert_graceful_shutdown(replacement_worker)

    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json() == {
        "pending": 0,
        "running": 0,
        "done": 2,
        "failed": 0,
        "total": 2,
    }