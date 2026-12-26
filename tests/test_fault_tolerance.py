import os
import signal
import subprocess
import sys
import time

from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import pytest

from common.constants import (
    JobStatus,
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)

from common.queue import TaskQueue
pytestmark = pytest.mark.usefixtures(
    "scheduler_process"
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

TASK_DURATION = 8

DEFAULT_TIMEOUT = 20


# --------------------------------------------------
# Managed Subprocess
# --------------------------------------------------

@dataclass
class ManagedProcess:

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
                "Process exited before intentional termination.\n"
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
    running=(),
):

    deadline = time.monotonic() + timeout

    while True:

        for managed in running:

            if managed.process.poll() is not None:

                pytest.fail(
                    f"Unexpected subprocess termination.\n"
                    f"{managed.logs()}"
                )

        value = predicate()

        if value:

            return value

        if time.monotonic() >= deadline:

            pytest.fail(
                f"Timeout while waiting for: "
                f"{description}"
            )

        time.sleep(0.05)


def wait_for_job(
    queue,
    job_id,
    status,
    attempts=None,
    running=(),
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
            f"{status} with attempts={attempts}"
        ),
        running=running,
    )


def submit_sleep_job(
    client,
    seconds=TASK_DURATION,
):

    response = client.post(
        "/jobs",
        json={
            "type": "sleep",
            "data": {
                "seconds": seconds,
            },
        },
    )

    assert response.status_code == 202, response.text

    return UUID(response.json()["id"])


def wait_for_execution(worker, job_id):

    wait_until(
        predicate=lambda: (
            f"executing job {job_id}"
            in worker.logs()
        ),
        description=(
            f"Worker to start executing job {job_id}"
        ),
        running=(worker,),
    )


def wait_for_worker_removal(
    redis_db,
    worker_id,
    running=(),
):

    wait_until(
        predicate=lambda: (
            not redis_db.sismember(
                REGISTERED_WORKERS_KEY,
                str(worker_id),
            )
        ),
        description=(
            f"Removal of worker {worker_id}"
        ),
        running=running,
    )

# --------------------------------------------------
# Subprocess Factory Fixture
# --------------------------------------------------

@pytest.fixture
def process_factory(redis_url, tmp_path):

    processes = []

    def start_process(module_name):

        env = os.environ.copy()

        env.update({
            "DTQ_REDIS_URL": redis_url,
            "DTQ_HEARTBEAT_INTERVAL_SECONDS": "1",
            "DTQ_HEARTBEAT_TTL_SECONDS": "4",
            "DTQ_REAPER_INTERVAL_SECONDS": "1",
            "DTQ_MAX_ATTEMPTS": "3",
            "DTQ_WORKER_POLL_INTERVAL_SECONDS": "0.05",
            "PYTHONUNBUFFERED": "1",
        })

        process_number = len(processes) + 1

        log_path = tmp_path / (
            f"{module_name}-{process_number}.log"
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

        managed = ManagedProcess(
            process=process,
            log_path=log_path,
        )

        processes.append(managed)

        if module_name == "worker.main":

            ready_message = (
                "Worker ready to process jobs."
            )

        elif module_name == "reaper.main":

            ready_message = (
                "Reaper service started."
            )

        else:

            raise ValueError(
                f"Unsupported module: {module_name}"
            )

        wait_until(
            predicate=lambda: (
                ready_message in managed.logs()
            ),
            description=(
                f"Startup of {module_name}"
            ),
            running=(managed,),
        )

        return managed

    yield start_process

    # Cleanup runs even when a test fails.

    for managed in reversed(processes):

        managed.stop()

# --------------------------------------------------
# Test 1: Worker Crash and Replacement
# --------------------------------------------------

def test_worker_crash_and_recovery(
    client,
    redis_db,
    process_factory,
):

    queue = TaskQueue(redis_db)

    reaper = process_factory(
        "reaper.main"
    )

    original_worker = process_factory(
        "worker.main"
    )

    job_id = submit_sleep_job(client)

    original_job = wait_for_job(
        queue,
        job_id,
        JobStatus.RUNNING,
        attempts=1,
        running=(original_worker, reaper),
    )

    old_worker_id = original_job.worker_id

    assert old_worker_id is not None

    wait_for_execution(
        original_worker,
        job_id,
    )

    # Abruptly terminate the worker process.

    crash_time = time.monotonic()

    original_worker.kill()

    recovered_job = wait_for_job(
        queue,
        job_id,
        JobStatus.PENDING,
        attempts=1,
        running=(reaper,),
    )

    recovery_latency = (
        time.monotonic() - crash_time
    )

    print(
        f"\nWorker crash recovery latency: "
        f"{recovery_latency:.3f} seconds"
    )

    assert recovered_job.worker_id is None

    assert recovered_job.claim_token is None

    assert recovered_job.error is not None

    wait_until(
        predicate=lambda: (
            redis_db.lrange(
                PENDING_QUEUE_KEY,
                0,
                -1,
            ) == [str(job_id)]
        ),
        description=(
            "Recovered job promotion "
            "to the pending queue"
        ),
        running=(reaper,),
    )

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    wait_for_worker_removal(
        redis_db,
        old_worker_id,
        running=(reaper,),
    )

    # Start a replacement worker.

    replacement_worker = process_factory(
        "worker.main"
    )

    replacement_job = wait_for_job(
        queue,
        job_id,
        JobStatus.RUNNING,
        attempts=2,
        running=(replacement_worker, reaper),
    )

    assert (
        replacement_job.worker_id
        != old_worker_id
    )

    assert (
        replacement_job.claim_token
        != original_job.claim_token
    )

    completed_job = wait_for_job(
        queue,
        job_id,
        JobStatus.DONE,
        attempts=2,
        running=(replacement_worker, reaper),
    )

    assert completed_job.result == {
        "slept_seconds": float(TASK_DURATION)
    }

    response = client.get(
        f"/jobs/{job_id}"
    )

    assert response.status_code == 200

    assert response.json()["status"] == "DONE"

    assert response.json()["attempts"] == 2

# --------------------------------------------------
# Test 2: Multiple Worker Failures
# --------------------------------------------------

def test_multiple_worker_crashes(
    client,
    redis_db,
    process_factory,
):

    queue = TaskQueue(redis_db)

    reaper = process_factory(
        "reaper.main"
    )

    worker_a = process_factory(
        "worker.main"
    )

    worker_b = process_factory(
        "worker.main"
    )

    job_a_id = submit_sleep_job(client)

    job_b_id = submit_sleep_job(client)

    running_job_a = wait_for_job(
        queue,
        job_a_id,
        JobStatus.RUNNING,
        attempts=1,
        running=(worker_a, worker_b, reaper),
    )

    running_job_b = wait_for_job(
        queue,
        job_b_id,
        JobStatus.RUNNING,
        attempts=1,
        running=(worker_a, worker_b, reaper),
    )

    assert running_job_a.worker_id is not None

    assert running_job_b.worker_id is not None

    assert (
        running_job_a.worker_id
        != running_job_b.worker_id
    )

    # Both jobs should be executing before termination.

    for worker in (worker_a, worker_b):

        wait_until(
            predicate=lambda: (
                f"executing job {job_a_id}"
                in worker.logs()
                or
                f"executing job {job_b_id}"
                in worker.logs()
            ),
            description="Worker task execution",
            running=(worker,),
        )

    # Terminate both workers.

    worker_a.kill()

    worker_b.kill()

    wait_for_job(
        queue,
        job_a_id,
        JobStatus.PENDING,
        attempts=1,
        running=(reaper,),
    )

    wait_for_job(
        queue,
        job_b_id,
        JobStatus.PENDING,
        attempts=1,
        running=(reaper,),
    )

    # --------------------------------------------------
    # NEW: Phase 5.3 Change
    # Wait for the scheduler to promote both delayed jobs.
    # --------------------------------------------------

    wait_until(
        predicate=lambda: (
            set(
                redis_db.lrange(
                    PENDING_QUEUE_KEY,
                    0,
                    -1,
                )
            ) == {
                str(job_a_id),
                str(job_b_id),
            }
        ),
        description=(
            "Both recovered jobs promoted "
            "to the pending queue"
        ),
        running=(reaper,),
    )

    # --------------------------------------------------
    # Existing implementation continues.
    # --------------------------------------------------

    pending_jobs = redis_db.lrange(
        PENDING_QUEUE_KEY,
        0,
        -1,
    )

    assert len(pending_jobs) == 2

    assert set(pending_jobs) == {
        str(job_a_id),
        str(job_b_id),
    }

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    wait_for_worker_removal(
        redis_db,
        running_job_a.worker_id,
        running=(reaper,),
    )

    wait_for_worker_removal(
        redis_db,
        running_job_b.worker_id,
        running=(reaper,),
    )

    # Start two replacement workers.

    replacement_a = process_factory(
        "worker.main"
    )

    replacement_b = process_factory(
        "worker.main"
    )

    completed_job_a = wait_for_job(
        queue,
        job_a_id,
        JobStatus.DONE,
        attempts=2,
        running=(
            replacement_a,
            replacement_b,
            reaper,
        ),
    )

    completed_job_b = wait_for_job(
        queue,
        job_b_id,
        JobStatus.DONE,
        attempts=2,
        running=(
            replacement_a,
            replacement_b,
            reaper,
        ),
    )

    expected_result = {
        "slept_seconds": float(TASK_DURATION)
    }

    assert completed_job_a.result == expected_result

    assert completed_job_b.result == expected_result

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

# --------------------------------------------------
# Test 3: Reaper Crash and Restart
# --------------------------------------------------

def test_reaper_restart_recovery(
    client,
    redis_db,
    process_factory,
):

    queue = TaskQueue(redis_db)

    original_reaper = process_factory(
        "reaper.main"
    )

    # Simulate an unexpected reaper crash.

    original_reaper.kill()

    worker = process_factory(
        "worker.main"
    )

    job_id = submit_sleep_job(client)

    running_job = wait_for_job(
        queue,
        job_id,
        JobStatus.RUNNING,
        attempts=1,
        running=(worker,),
    )

    worker_id = running_job.worker_id

    assert worker_id is not None

    wait_for_execution(
        worker,
        job_id,
    )

    worker.kill()

    # Wait until the worker's heartbeat expires.

    wait_until(
        predicate=lambda: (
            not redis_db.exists(
                worker_heartbeat_key(worker_id)
            )
        ),
        description="Worker heartbeat expiration",
    )

    # No reaper is currently running.
    # Therefore, recovery must not have occurred.

    stored_job = queue.get_job(job_id)

    assert stored_job.status == JobStatus.RUNNING

    assert stored_job.worker_id == worker_id

    assert redis_db.sismember(
        REGISTERED_WORKERS_KEY,
        str(worker_id),
    )

    # Start a replacement reaper.

    replacement_reaper = process_factory(
        "reaper.main"
    )

    recovered_job = wait_for_job(
        queue,
        job_id,
        JobStatus.PENDING,
        attempts=1,
        running=(replacement_reaper,),
    )

    assert recovered_job.worker_id is None

    assert recovered_job.claim_token is None

    wait_for_worker_removal(
        redis_db,
        worker_id,
        running=(replacement_reaper,),
    )

    replacement_worker = process_factory(
        "worker.main"
    )

    completed_job = wait_for_job(
        queue,
        job_id,
        JobStatus.DONE,
        attempts=2,
        running=(
            replacement_reaper,
            replacement_worker,
        ),
    )

    assert completed_job.result == {
        "slept_seconds": float(TASK_DURATION)
    }

# --------------------------------------------------
# Test 4: Repeated Worker Crashes
# --------------------------------------------------

def test_retry_exhaustion_after_worker_crashes(
    client,
    redis_db,
    process_factory,
):

    queue = TaskQueue(redis_db)

    reaper = process_factory(
        "reaper.main"
    )

    job_id = submit_sleep_job(client)

    initial_job = queue.get_job(job_id)

    max_attempts = initial_job.max_attempts

    assert max_attempts == 3

    crashed_worker_ids = set()

    for attempt in range(
        1,
        max_attempts + 1,
    ):

        worker = process_factory(
            "worker.main"
        )

        running_job = wait_for_job(
            queue,
            job_id,
            JobStatus.RUNNING,
            attempts=attempt,
            running=(worker, reaper),
        )

        worker_id = running_job.worker_id

        assert worker_id is not None

        assert worker_id not in crashed_worker_ids

        crashed_worker_ids.add(worker_id)

        wait_for_execution(
            worker,
            job_id,
        )

        print(
            f"\nCrashing worker on attempt "
            f"{attempt}/{max_attempts}"
        )

        worker.kill()

        if attempt < max_attempts:

            expected_status = JobStatus.PENDING

        else:

            expected_status = JobStatus.FAILED

        recovered_job = wait_for_job(
            queue,
            job_id,
            expected_status,
            attempts=attempt,
            running=(reaper,),
        )

        assert recovered_job.worker_id is None

        assert recovered_job.claim_token is None

        wait_for_worker_removal(
            redis_db,
            worker_id,
            running=(reaper,),
        )

    final_job = queue.get_job(job_id)

    assert final_job.status == JobStatus.FAILED

    assert final_job.attempts == max_attempts

    assert final_job.completed_at is not None

    assert final_job.error is not None

    assert final_job.result is None

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == 0

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert len(crashed_worker_ids) == 3

    response = client.get(
        f"/jobs/{job_id}"
    )

    assert response.status_code == 200

    assert response.json()["status"] == "FAILED"

    assert response.json()["attempts"] == 3

# --------------------------------------------------
# Test 5: Frozen Worker and Stale Ownership
# --------------------------------------------------

def test_frozen_worker_cannot_finalize_recovered_job(
    client,
    redis_db,
    process_factory,
):

    queue = TaskQueue(redis_db)

    reaper = process_factory(
        "reaper.main"
    )

    original_worker = process_factory(
        "worker.main"
    )

    job_id = submit_sleep_job(client)

    original_job = wait_for_job(
        queue,
        job_id,
        JobStatus.RUNNING,
        attempts=1,
        running=(original_worker, reaper),
    )

    old_worker_id = original_job.worker_id

    assert old_worker_id is not None

    wait_for_execution(
        original_worker,
        job_id,
    )

    # Suspend the entire worker process.

    original_worker.process.send_signal(
        signal.SIGSTOP
    )

    try:

        # Heartbeat expires while the worker is frozen.

        recovered_job = wait_for_job(
            queue,
            job_id,
            JobStatus.PENDING,
            attempts=1,
            running=(reaper,),
        )

        assert recovered_job.worker_id is None

        wait_for_worker_removal(
            redis_db,
            old_worker_id,
            running=(reaper,),
        )

        replacement_worker = process_factory(
            "worker.main"
        )

        replacement_job = wait_for_job(
            queue,
            job_id,
            JobStatus.RUNNING,
            attempts=2,
            running=(
                replacement_worker,
                reaper,
            ),
        )

        assert (
            replacement_job.worker_id
            != old_worker_id
        )

        assert (
            replacement_job.claim_token
            != original_job.claim_token
        )

        # Resume the original worker.
        # It no longer has valid job ownership.

        original_worker.process.send_signal(
            signal.SIGCONT
        )

        wait_until(
            predicate=lambda: (
                original_worker.process.poll()
                is not None
            ),
            description=(
                "Original worker to exit "
                "after losing its lease"
            ),
        )

        assert (
            original_worker.process.returncode
            == 1
        )

        assert (
            f"Job {job_id} completed successfully"
            not in original_worker.logs()
        )

        completed_job = wait_for_job(
            queue,
            job_id,
            JobStatus.DONE,
            attempts=2,
            running=(
                replacement_worker,
                reaper,
            ),
        )

        assert completed_job.result == {
            "slept_seconds": float(TASK_DURATION)
        }

        wait_until(
            predicate=lambda: (
                f"Job {job_id} completed successfully"
                in replacement_worker.logs()
            ),
            description="Replacement worker completion log",
            running=(replacement_worker,),
        )

    finally:

        # Never leave a suspended process behind
        # if an assertion fails.

        if original_worker.process.poll() is None:

            original_worker.process.send_signal(
                signal.SIGCONT
            )