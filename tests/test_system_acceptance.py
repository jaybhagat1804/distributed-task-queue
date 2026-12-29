
import os
import sys
import time

from contextlib import ExitStack

from common.constants import (
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
)

from common.dead_letter_queue import DeadLetterQueue


SUCCESSFUL_JOB_COUNT = 4

TASK_DURATION = 1

SYSTEM_TIMEOUT = 45


def build_system_environment(
    redis_url: str,
) -> dict[str, str]:

    env = os.environ.copy()

    env.update(
        {
            "DTQ_REDIS_URL": redis_url,
            "DTQ_MAX_ATTEMPTS": "3",
            "DTQ_HEARTBEAT_INTERVAL_SECONDS": "1",
            "DTQ_HEARTBEAT_TTL_SECONDS": "6",
            "DTQ_WORKER_POLL_INTERVAL_SECONDS": "0.1",
            "DTQ_REAPER_INTERVAL_SECONDS": "1",
            "DTQ_SCHEDULER_INTERVAL_SECONDS": "0.1",
            "DTQ_RETRY_BASE_DELAY_SECONDS": "1",
            "DTQ_RETRY_BACKOFF_MULTIPLIER": "2",
            "DTQ_RETRY_MAX_DELAY_SECONDS": "2",
            "PYTHONUNBUFFERED": "1",
        }
    )

    return env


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

    assert response.status_code == 202, (
        response.text
    )

    return response.json()


def read_job(
    client,
    job_id,
):

    response = client.get(
        f"/jobs/{job_id}"
    )

    assert response.status_code == 200, (
        response.text
    )

    return response.json()


def collect_service_logs(
    services,
) -> str:

    output = []

    for name, process, log_path in services:

        logs = ""

        if log_path.exists():

            logs = log_path.read_text(
                encoding="utf-8",
                errors="replace",
            )

        output.append(
            f"\nService: {name}\n"
            f"Exit code: {process.poll()}\n"
            f"{logs}"
        )

    return "\n".join(output)


def wait_for_terminal_jobs(
    client,
    job_ids,
    services,
):

    deadline = (
        time.monotonic()
        + SYSTEM_TIMEOUT
    )

    last_snapshot = {}

    terminal_statuses = {
        "DONE",
        "FAILED",
    }

    while time.monotonic() < deadline:

        for name, process, _ in services:

            assert process.poll() is None, (
                f"Service {name} exited unexpectedly."
                f"{collect_service_logs(services)}"
            )

        last_snapshot = {
            job_id: read_job(
                client,
                job_id,
            )
            for job_id in job_ids
        }

        if all(
            job["status"] in terminal_statuses
            for job in last_snapshot.values()
        ):

            return last_snapshot

        time.sleep(0.1)

    raise AssertionError(
        "System did not finish processing all jobs."
        f"\nLast snapshot: {last_snapshot}"
        f"\n{collect_service_logs(services)}"
    )


def test_complete_distributed_system(
    client,
    redis_url,
    redis_db,
    managed_service_process,
    assert_queue_invariants,
    tmp_path,
):

    # --------------------------------------------------------
    # Stage 1: Initial API health verification
    # --------------------------------------------------------

    assert client.get(
        "/health"
    ).status_code == 200

    assert client.get(
        "/ready"
    ).status_code == 200

    assert client.get(
        "/stats"
    ).json()["total"] == 0

    # --------------------------------------------------------
    # Stage 2: Submit a mixed workload
    # --------------------------------------------------------

    successful_job_ids = []

    for _ in range(
        SUCCESSFUL_JOB_COUNT
    ):

        job = submit_job(
            client,
            task_type="sleep",
            data={
                "seconds": TASK_DURATION,
            },
        )

        assert job["status"] == "PENDING"

        successful_job_ids.append(
            job["id"]
        )

    failing_job = submit_job(
        client,
        task_type="fail",
        data={},
    )

    failing_job_id = failing_job["id"]

    assert failing_job["max_attempts"] == 3

    all_job_ids = [
        *successful_job_ids,
        failing_job_id,
    ]

    total_jobs = len(
        all_job_ids
    )

    assert redis_db.llen(
        PENDING_QUEUE_KEY
    ) == total_jobs

    assert redis_db.llen(
        PROCESSING_QUEUE_KEY
    ) == 0

    assert_queue_invariants()

    # --------------------------------------------------------
    # Stage 3: Start the background services
    # --------------------------------------------------------

    services = []

    env = build_system_environment(
        redis_url
    )

    service_definitions = (
        ("reaper", "reaper.main"),
        ("scheduler", "scheduler.main"),
        ("worker-a", "worker.main"),
        ("worker-b", "worker.main"),
    )

    with ExitStack() as stack:

        for service_name, module in service_definitions:

            log_path = (
                tmp_path
                / f"{service_name}.log"
            )

            process = stack.enter_context(
                managed_service_process(
                    command=[
                        sys.executable,
                        "-m",
                        module,
                    ],
                    env=env,
                    log_path=log_path,
                )
            )

            services.append(
                (
                    service_name,
                    process,
                    log_path,
                )
            )

        # ----------------------------------------------------
        # Stage 4: Wait for terminal state
        # ----------------------------------------------------

        completed_jobs = wait_for_terminal_jobs(
            client,
            all_job_ids,
            services,
        )

        # ----------------------------------------------------
        # Stage 5: Verify successful jobs
        # ----------------------------------------------------

        for job_id in successful_job_ids:

            job = completed_jobs[job_id]

            assert job["status"] == "DONE"

            assert job["attempts"] == 1

            assert job["result"] == {
                "slept_seconds": float(
                    TASK_DURATION
                )
            }

        # ----------------------------------------------------
        # Stage 6: Verify retry exhaustion
        # ----------------------------------------------------

        final_failed_job = completed_jobs[
            failing_job_id
        ]

        assert (
            final_failed_job["status"]
            == "FAILED"
        )

        assert (
            final_failed_job["attempts"]
            == final_failed_job["max_attempts"]
            == 3
        )

        # ----------------------------------------------------
        # Stage 7: Verify final queue state
        # ----------------------------------------------------

        assert redis_db.llen(
            PENDING_QUEUE_KEY
        ) == 0

        assert redis_db.llen(
            PROCESSING_QUEUE_KEY
        ) == 0

        assert redis_db.zcard(
            DELAYED_QUEUE_KEY
        ) == 0

        dead_letter_queue = DeadLetterQueue(
            redis_db
        )

        assert (
            dead_letter_queue.get_count()
            == 1
        )

        # ----------------------------------------------------
        # Stage 8: Verify API statistics
        # ----------------------------------------------------

        stats_response = client.get(
            "/stats"
        )

        assert stats_response.status_code == 200

        assert stats_response.json() == {
            "pending": 0,
            "running": 0,
            "done": SUCCESSFUL_JOB_COUNT,
            "failed": 1,
            "total": total_jobs,
        }

        # ----------------------------------------------------
        # Stage 9: Verify monitoring endpoints
        # ----------------------------------------------------

        monitoring_endpoints = (
            "/monitoring/stats",
            "/monitoring/workers",
            "/monitoring/jobs",
        )

        for endpoint in monitoring_endpoints:

            response = client.get(
                endpoint
            )

            assert response.status_code == 200, (
                f"{endpoint}: {response.text}"
            )

        assert_queue_invariants()

        # ExitStack shuts down the services.

    # --------------------------------------------------------
    # Stage 10: Verify state after service shutdown
    # --------------------------------------------------------

    for _, process, _ in services:

        assert process.poll() is not None

    assert_queue_invariants()

    assert client.get(
        "/ready"
    ).status_code == 200
