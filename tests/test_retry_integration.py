import os
import signal
import subprocess
import sys
import time

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from threading import Barrier
from uuid import UUID

import pytest

from common.constants import (
    JobStatus,
    DELAYED_QUEUE_KEY,
    DEAD_LETTER_QUEUE_KEY,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    REGISTERED_WORKERS_KEY,
    REDRIVEN_JOBS_KEY,
    job_key,
)

from common.queue import TaskQueue


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_TIMEOUT = 25

BASE_RETRY_DELAY = 2

RETRY_MULTIPLIER = 2

TASK_DURATION = 8

ADMIN_TOKEN = "test-only-admin-token"

# --------------------------------------------------
# Managed Application Service
# --------------------------------------------------

@dataclass
class ManagedService:

    process: subprocess.Popen

    log_path: Path

    def logs(self) -> str:

        return self.log_path.read_text(
            encoding="utf-8",
            errors="replace",
        )

    def kill(self) -> None:

        if self.process.poll() is not None:

            raise AssertionError(
                "Service exited unexpectedly.\n"
                + self.logs()
            )

        self.process.kill()

        return_code = self.process.wait(
            timeout=5
        )

        assert return_code == -signal.SIGKILL

    def stop(self) -> None:

        if self.process.poll() is not None:

            return

        self.process.terminate()

        try:

            self.process.wait(timeout=12)

        except subprocess.TimeoutExpired:

            self.process.kill()

            self.process.wait(timeout=5)

# --------------------------------------------------
# Helper Functions
# --------------------------------------------------

def wait_until(
    predicate,
    description,
    timeout=DEFAULT_TIMEOUT,
    services=(),
):

    deadline = time.monotonic() + timeout

    while True:

        for service in services:

            if service.process.poll() is not None:

                pytest.fail(
                    "Unexpected service termination.\n"
                    + service.logs()
                )

        value = predicate()

        if value:

            return value

        if time.monotonic() >= deadline:

            logs = "\n".join(
                service.logs()
                for service in services
            )

            pytest.fail(
                f"Timeout while waiting for: "
                f"{description}\n{logs}"
            )

        time.sleep(0.05)


def redis_time_ms(redis_db):

    seconds, microseconds = redis_db.time()

    return (
        seconds * 1000
        + microseconds // 1000
    )


def submit_job(
    client,
    task_type,
    data,
):

    response = client.post(
        "/jobs",
        json={
            "type": task_type,
            "data": data,
        },
    )

    assert response.status_code == 202, response.text

    return UUID(
        response.json()["id"]
    )


def wait_for_job(
    queue,
    job_id,
    status,
    attempts=None,
    services=(),
):

    def check_job():

        job = queue.get_job(job_id)

        if job is None:

            return None

        if job.status != status:

            return None

        if (
            attempts is not None
            and job.attempts != attempts
        ):

            return None

        return job

    return wait_until(
        predicate=check_job,
        description=(
            f"Job {job_id} to reach "
            f"{status}, attempts={attempts}"
        ),
        services=services,
    )


def wait_for_delayed_retry(
    redis_db,
    job_id,
    attempts,
    services=(),
):

    def check_delayed_job():

        with redis_db.pipeline(
            transaction=True
        ) as pipeline:

            pipeline.hgetall(
                job_key(job_id)
            )

            pipeline.zscore(
                DELAYED_QUEUE_KEY,
                str(job_id),
            )

            record, retry_score = (
                pipeline.execute()
            )

        if not record:

            return None

        if record.get("status") != "PENDING":

            return None

        if int(record["attempts"]) != attempts:

            return None

        if retry_score is None:

            return None

        return int(retry_score)

    return wait_until(
        predicate=check_delayed_job,
        description=(
            f"Job {job_id} to enter delayed queue "
            f"after attempt {attempts}"
        ),
        services=services,
    )


def assert_empty_executable_queues(redis_db):

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert redis_db.zcard(
        DELAYED_QUEUE_KEY
    ) == 0

# --------------------------------------------------
# Application Service Factory
# --------------------------------------------------

@pytest.fixture
def service_factory(
    redis_url,
    tmp_path,
):

    services = []

    def start_service(module_name):

        ready_messages = {
            "worker.main":
                "Worker ready to process jobs.",

            "reaper.main":
                "Reaper service started.",

            "scheduler.main":
                "Scheduler service started.",
        }

        if module_name not in ready_messages:

            raise ValueError(
                f"Unsupported service: {module_name}"
            )

        env = os.environ.copy()

        env.update({
            "DTQ_REDIS_URL": redis_url,

            "DTQ_HEARTBEAT_INTERVAL_SECONDS": "1",

            "DTQ_HEARTBEAT_TTL_SECONDS": "4",

            "DTQ_REAPER_INTERVAL_SECONDS": "1",

            "DTQ_WORKER_POLL_INTERVAL_SECONDS": "0.05",

            "DTQ_MAX_ATTEMPTS": "3",

            "DTQ_RETRY_BASE_DELAY_SECONDS": (
                str(BASE_RETRY_DELAY)
            ),

            "DTQ_RETRY_BACKOFF_MULTIPLIER": (
                str(RETRY_MULTIPLIER)
            ),

            "DTQ_RETRY_MAX_DELAY_SECONDS": "60",

            "DTQ_SCHEDULER_INTERVAL_SECONDS": "0.1",

            "DTQ_SCHEDULER_BATCH_SIZE": "100",

            "PYTHONUNBUFFERED": "1",
        })

        log_path = tmp_path / (
            f"{module_name}-{len(services) + 1}.log"
        )

        with log_path.open(
            "w",
            encoding="utf-8",
        ) as log_file:

            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    module_name,
                ],
                cwd=PROJECT_ROOT,
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )

        service = ManagedService(
            process=process,
            log_path=log_path,
        )

        services.append(service)

        ready_message = ready_messages[
            module_name
        ]

        wait_until(
            predicate=lambda: (
                ready_message in service.logs()
            ),
            description=(
                f"Startup of {module_name}"
            ),
            services=(service,),
        )

        return service

    try:

        yield start_service

    finally:

        for service in reversed(services):

            service.stop()


# --------------------------------------------------
# Authenticated API Client
# --------------------------------------------------

@pytest.fixture
def admin_client(
    monkeypatch,
    request,
):

    monkeypatch.setenv(
        "DTQ_DLQ_ADMIN_TOKEN",
        ADMIN_TOKEN,
    )

    return request.getfixturevalue(
        "client"
    )

# --------------------------------------------------
# Test 1: Exponential Backoff and DLQ Insertion
# --------------------------------------------------

def test_exponential_backoff_integration(
    client,
    redis_db,
    service_factory,
):

    queue = TaskQueue(redis_db)

    scheduler = service_factory(
        "scheduler.main"
    )

    worker = service_factory(
        "worker.main"
    )

    services = (
        scheduler,
        worker,
    )

    before_ms = redis_time_ms(
        redis_db
    )

    start_time = time.monotonic()

    job_id = submit_job(
        client,
        task_type="fail",
        data={},
    )

    # Attempt 1 fails.
    # Expected delay: 2 seconds.

    first_retry_at = wait_for_delayed_retry(
        redis_db,
        job_id,
        attempts=1,
        services=services,
    )

    assert first_retry_at >= (
        before_ms
        + BASE_RETRY_DELAY * 1000
    )

    # Attempt 2 fails.
    # Expected delay: 4 seconds.

    second_retry_at = wait_for_delayed_retry(
        redis_db,
        job_id,
        attempts=2,
        services=services,
    )

    second_delay_ms = (
        BASE_RETRY_DELAY
        * RETRY_MULTIPLIER
        * 1000
    )

    assert second_retry_at >= (
        first_retry_at
        + second_delay_ms
    )

    # Attempt 3 fails permanently.

    failed_job = wait_for_job(
        queue,
        job_id,
        JobStatus.FAILED,
        attempts=3,
        services=services,
    )

    elapsed = (
        time.monotonic() - start_time
    )

    minimum_delay = (
        BASE_RETRY_DELAY
        + BASE_RETRY_DELAY * RETRY_MULTIPLIER
    )

    assert elapsed >= minimum_delay - 0.1

    assert redis_time_ms(
        redis_db
    ) >= second_retry_at

    assert failed_job.error is not None

    assert redis_db.sismember(
        DEAD_LETTER_QUEUE_KEY,
        str(job_id),
    )

    assert redis_db.scard(
        DEAD_LETTER_QUEUE_KEY
    ) == 1

    assert_empty_executable_queues(
        redis_db
    )

    print(
        f"\nConfigured retry waiting time: "
        f"{minimum_delay} seconds"
    )

    print(
        f"Observed completion time: "
        f"{elapsed:.3f} seconds"
    )

# --------------------------------------------------
# Test 2: Scheduler Crash and Recovery
# --------------------------------------------------

def test_scheduler_restart_recovery(
    client,
    redis_db,
    service_factory,
):

    queue = TaskQueue(redis_db)

    original_scheduler = service_factory(
        "scheduler.main"
    )

    worker = service_factory(
        "worker.main"
    )

    job_id = submit_job(
        client,
        task_type="fail",
        data={},
    )

    retry_at = wait_for_delayed_retry(
        redis_db,
        job_id,
        attempts=1,
        services=(
            original_scheduler,
            worker,
        ),
    )

    # Abrupt scheduler termination.

    original_scheduler.kill()

    # Wait until the retry has become eligible.

    wait_until(
        predicate=lambda: (
            redis_time_ms(redis_db)
            >= retry_at
        ),
        description="Retry timestamp to pass",
        services=(worker,),
    )

    # No scheduler is running, so the job
    # must remain in the delayed queue.

    stored_job = queue.get_job(job_id)

    assert stored_job.status == JobStatus.PENDING

    assert stored_job.attempts == 1

    assert redis_db.zscore(
        DELAYED_QUEUE_KEY,
        str(job_id),
    ) == retry_at

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    # Restart the scheduler.

    replacement_scheduler = service_factory(
        "scheduler.main"
    )

    failed_job = wait_for_job(
        queue,
        job_id,
        JobStatus.FAILED,
        attempts=3,
        services=(
            replacement_scheduler,
            worker,
        ),
    )

    assert failed_job.error is not None

    assert redis_db.sismember(
        DEAD_LETTER_QUEUE_KEY,
        str(job_id),
    )

    assert_empty_executable_queues(
        redis_db
    )

# --------------------------------------------------
# Test 3: Concurrent Schedulers and Workers
# --------------------------------------------------

def test_concurrent_scheduler_integration(
    client,
    redis_db,
    service_factory,
):

    queue = TaskQueue(redis_db)

    scheduler_a = service_factory(
        "scheduler.main"
    )

    scheduler_b = service_factory(
        "scheduler.main"
    )

    worker_a = service_factory(
        "worker.main"
    )

    worker_b = service_factory(
        "worker.main"
    )

    services = (
        scheduler_a,
        scheduler_b,
        worker_a,
        worker_b,
    )

    job_ids = [

        submit_job(
            client,
            task_type="fail",
            data={},
        )

        for _ in range(4)
    ]

    for job_id in job_ids:

        failed_job = wait_for_job(
            queue,
            job_id,
            JobStatus.FAILED,
            attempts=3,
            services=services,
        )

        assert failed_job.error is not None

    # Every job must enter the DLQ exactly once.

    dead_letter_jobs = redis_db.smembers(
        DEAD_LETTER_QUEUE_KEY
    )

    assert dead_letter_jobs == {
        str(job_id)
        for job_id in job_ids
    }

    assert redis_db.scard(
        DEAD_LETTER_QUEUE_KEY
    ) == 4

    # Verify actual execution counts using worker logs.

    combined_logs = (
        worker_a.logs()
        + "\n"
        + worker_b.logs()
    )

    for job_id in job_ids:

        execution_count = combined_logs.count(
            f"executing job {job_id} |"
        )

        assert execution_count == 3

    assert_empty_executable_queues(
        redis_db
    )

    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json() == {
        "pending": 0,
        "running": 0,
        "done": 0,
        "failed": 4,
        "total": 4,
    }

# --------------------------------------------------
# Test 4: Crash Recovery, DLQ and Redrive
# --------------------------------------------------

def test_crash_recovery_and_concurrent_redrive(
    admin_client,
    redis_db,
    service_factory,
):

    queue = TaskQueue(redis_db)

    scheduler = service_factory(
        "scheduler.main"
    )

    reaper = service_factory(
        "reaper.main"
    )

    infrastructure = (
        scheduler,
        reaper,
    )

    job_id = submit_job(
        admin_client,
        task_type="sleep",
        data={
            "seconds": TASK_DURATION
        },
    )

    initial_job = queue.get_job(job_id)

    assert initial_job.max_attempts == 3

    crashed_worker_ids = set()

    # Crash a different worker on every attempt.

    for attempt in range(1, 4):

        worker = service_factory(
            "worker.main"
        )

        running_job = wait_for_job(
            queue,
            job_id,
            JobStatus.RUNNING,
            attempts=attempt,
            services=(
                worker,
                scheduler,
                reaper,
            ),
        )

        worker_id = running_job.worker_id

        assert worker_id is not None

        assert worker_id not in (
            crashed_worker_ids
        )

        crashed_worker_ids.add(worker_id)

        wait_until(
            predicate=lambda: (
                f"executing job {job_id}"
                in worker.logs()
            ),
            description="Worker task execution",
            services=(worker,),
        )

        print(
            f"\nCrashing worker on attempt "
            f"{attempt}/3"
        )

        worker.kill()

        if attempt < 3:

            retry_at = wait_for_delayed_retry(
                redis_db,
                job_id,
                attempts=attempt,
                services=infrastructure,
            )

            assert retry_at > 0

            assert not redis_db.sismember(
                DEAD_LETTER_QUEUE_KEY,
                str(job_id),
            )

        else:

            failed_job = wait_for_job(
                queue,
                job_id,
                JobStatus.FAILED,
                attempts=3,
                services=infrastructure,
            )

            assert failed_job.error is not None

        wait_until(
            predicate=lambda: (
                not redis_db.sismember(
                    REGISTERED_WORKERS_KEY,
                    str(worker_id),
                )
            ),
            description=(
                f"Cleanup of worker {worker_id}"
            ),
            services=infrastructure,
        )

    # Verify permanent failure.

    original_failed_job = queue.get_job(
        job_id
    )

    assert original_failed_job.status == (
        JobStatus.FAILED
    )

    assert original_failed_job.attempts == 3

    assert redis_db.sismember(
        DEAD_LETTER_QUEUE_KEY,
        str(job_id),
    )

    assert_empty_executable_queues(
        redis_db
    )

    # Inspect failed job through protected API.

    headers = {
        "X-DTQ-Admin-Token": ADMIN_TOKEN
    }

    response = admin_client.get(
        f"/dlq/{job_id}",
        headers=headers,
    )

    assert response.status_code == 200

    assert response.json()["status"] == "FAILED"

    assert response.json()["attempts"] == 3

    # Send two concurrent redrive requests.

    barrier = Barrier(2)

    def redrive_request():

        barrier.wait(timeout=5)

        response = admin_client.post(
            f"/dlq/{job_id}/redrive",
            headers=headers,
        )

        assert (
            response.status_code == 202
        ), response.text

        return response.json()

    with ThreadPoolExecutor(
        max_workers=2
    ) as executor:

        future_a = executor.submit(
            redrive_request
        )

        future_b = executor.submit(
            redrive_request
        )

        result_a = future_a.result(
            timeout=10
        )

        result_b = future_b.result(
            timeout=10
        )

    # Both requests must return the same job.

    assert result_a == result_b

    replacement_job_id = UUID(
        result_a["job_id"]
    )

    assert replacement_job_id != job_id

    assert result_a["source_job_id"] == str(
        job_id
    )

    replacement_job = queue.get_job(
        replacement_job_id
    )

    assert replacement_job is not None

    assert replacement_job.status == (
        JobStatus.PENDING
    )

    assert replacement_job.attempts == 0

    assert replacement_job.max_attempts == 3

    assert replacement_job.data == (
        original_failed_job.data
    )

    assert replacement_job.type == (
        original_failed_job.type
    )

    # Exactly one replacement job should exist
    # in the executable pending queue.

    assert redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    ) == [str(replacement_job_id)]

    assert redis_db.hget(
        REDRIVEN_JOBS_KEY,
        str(job_id),
    ) == str(replacement_job_id)

    assert redis_db.scard(
        DEAD_LETTER_QUEUE_KEY
    ) == 0

    # Start a healthy replacement worker.

    healthy_worker = service_factory(
        "worker.main"
    )

    completed_job = wait_for_job(
        queue,
        replacement_job_id,
        JobStatus.DONE,
        attempts=1,
        services=(
            healthy_worker,
            scheduler,
            reaper,
        ),
    )

    assert completed_job.result == {
        "slept_seconds": float(TASK_DURATION)
    }

    # Verify the original job remains unchanged.

    assert queue.get_job(
        job_id
    ) == original_failed_job

    assert_empty_executable_queues(
        redis_db
    )

    # Verify final statistics.

    response = admin_client.get(
        "/stats"
    )

    assert response.status_code == 200

    assert response.json() == {
        "pending": 0,
        "running": 0,
        "done": 1,
        "failed": 1,
        "total": 2,
    }

    print(
        "\nOriginal failed job:",
        job_id,
    )

    print(
        "Successfully redriven job:",
        replacement_job_id,
    )