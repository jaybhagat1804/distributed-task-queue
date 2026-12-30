
import json
import os
import subprocess
import sys
import time

from pathlib import Path
from typing import Final
from uuid import uuid4


PROJECT_ROOT: Final[Path] = (
    Path(__file__).resolve().parents[1]
)

TEST_PROJECT: Final[str] = (
    f"dtq-scale-test-{uuid4().hex[:8]}"
)

WORKER_COUNT: Final[int] = 4

BATCH_SIZE: Final[int] = 8

TASK_DURATION: Final[int] = 3

CRASH_TASK_DURATION: Final[int] = 10

STARTUP_TIMEOUT: Final[int] = 90

JOB_TIMEOUT: Final[int] = 90


# ============================================================
# Isolated test configuration
# ============================================================


TEST_ENV = os.environ.copy()

TEST_ENV.update(
    {
        "DTQ_MAX_ATTEMPTS": "3",
        "DTQ_HEARTBEAT_INTERVAL_SECONDS": "1",
        "DTQ_HEARTBEAT_TTL_SECONDS": "6",
        "DTQ_WORKER_POLL_INTERVAL_SECONDS": "0.1",
        "DTQ_REAPER_INTERVAL_SECONDS": "1",
        "DTQ_SCHEDULER_INTERVAL_SECONDS": "0.1",
        "DTQ_RETRY_BASE_DELAY_SECONDS": "1",
        "DTQ_RETRY_BACKOFF_MULTIPLIER": "2",
        "DTQ_RETRY_MAX_DELAY_SECONDS": "2",
        "DTQ_DLQ_ADMIN_TOKEN": "",
    }
)


# ============================================================
# Docker command helpers
# ============================================================


def docker(
    *args: str,
    timeout: int = 120,
) -> str:

    result = subprocess.run(
        ["docker", *args],
        cwd=PROJECT_ROOT,
        env=TEST_ENV,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"Docker command failed: {' '.join(args)}\n"
            f"{result.stderr}\n"
            f"{result.stdout}"
        )

    return result.stdout.strip()


def compose(
    *args: str,
    timeout: int = 120,
) -> str:

    return docker(
        "compose",
        "-p",
        TEST_PROJECT,
        *args,
        timeout=timeout,
    )


def worker_container_ids() -> list[str]:

    output = compose(
        "ps",
        "--status",
        "running",
        "-q",
        "worker",
    )

    return output.splitlines()


def container_logs(
    container_id: str,
) -> str:

    result = subprocess.run(
        [
            "docker",
            "logs",
            container_id,
        ],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )

    return (
        result.stdout
        + result.stderr
    )


def verify_worker_container(
    container_id: str,
) -> None:

    labels = json.loads(
        docker(
            "inspect",
            "--format",
            "{{json .Config.Labels}}",
            container_id,
        )
    )

    if (
        labels.get(
            "com.docker.compose.project"
        ) != TEST_PROJECT
        or labels.get(
            "com.docker.compose.service"
        ) != "worker"
    ):

        raise RuntimeError(
            "Refusing to terminate a container "
            "outside the isolated worker service."
        )


def container_is_running(
    container_id: str,
) -> bool:

    return docker(
        "inspect",
        "--format",
        "{{.State.Running}}",
        container_id,
    ) == "true"


# ============================================================
# API helpers
# ============================================================


API_HELPER = """
import json
import sys

from urllib.request import Request, urlopen

base_url = "http://127.0.0.1:8000"

requests = json.loads(sys.argv[1])

results = []

for item in requests:

    payload = item.get("data")

    body = (
        json.dumps(payload).encode("utf-8")
        if payload is not None
        else None
    )

    request = Request(
        base_url + item["path"],
        data=body,
        method=item["method"],
        headers={
            "Content-Type": "application/json",
        },
    )

    with urlopen(request, timeout=5) as response:

        results.append(
            {
                "status_code": response.status,
                "body": json.load(response),
            }
        )

print(json.dumps(results))
"""


def api_batch(
    requests: list[dict],
) -> list[dict]:

    output = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        API_HELPER,
        json.dumps(requests),
        timeout=30,
    )

    return json.loads(output)


def get_jobs(
    job_ids: list[str],
) -> list[dict]:

    responses = api_batch(
        [
            {
                "method": "GET",
                "path": f"/jobs/{job_id}",
            }
            for job_id in job_ids
        ]
    )

    for response in responses:

        assert response["status_code"] == 200

    return [
        response["body"]
        for response in responses
    ]


def submit_sleep_jobs(
    count: int,
    duration: int,
) -> list[str]:

    responses = api_batch(
        [
            {
                "method": "POST",
                "path": "/jobs",
                "data": {
                    "type": "sleep",
                    "data": {
                        "seconds": duration,
                    },
                },
            }
            for _ in range(count)
        ]
    )

    for response in responses:

        assert response["status_code"] == 202

    return [
        response["body"]["id"]
        for response in responses
    ]


# ============================================================
# Worker and job synchronization helpers
# ============================================================


def wait_for_workers(
    expected_count: int,
) -> list[str]:

    deadline = (
        time.monotonic()
        + STARTUP_TIMEOUT
    )

    while time.monotonic() < deadline:

        container_ids = worker_container_ids()

        if len(container_ids) == expected_count:

            all_ready = all(
                "Worker ready to process jobs."
                in container_logs(container_id)
                for container_id in container_ids
            )

            if all_ready:

                return container_ids

        time.sleep(0.5)

    raise AssertionError(
        f"Expected {expected_count} ready workers."
    )


def wait_for_completed_jobs(
    job_ids: list[str],
    expected_attempts: int,
    duration: int,
) -> list[dict]:

    deadline = (
        time.monotonic()
        + JOB_TIMEOUT
    )

    last_snapshot = []

    while time.monotonic() < deadline:

        last_snapshot = get_jobs(job_ids)

        if any(
            job["status"] == "FAILED"
            for job in last_snapshot
        ):

            raise AssertionError(
                f"Unexpected job failure: {last_snapshot}"
            )

        if all(
            job["status"] == "DONE"
            for job in last_snapshot
        ):

            for job in last_snapshot:

                assert (
                    job["attempts"]
                    == expected_attempts
                ), job

                assert job["result"] == {
                    "slept_seconds": float(duration)
                }, job

            return last_snapshot

        time.sleep(0.2)

    raise AssertionError(
        "Jobs did not complete before deadline.\n"
        f"Last snapshot: {last_snapshot}"
    )


def find_executing_worker(
    job_id: str,
    container_ids: list[str],
) -> str:

    deadline = (
        time.monotonic()
        + 15
    )

    marker = f"executing job {job_id}"

    while time.monotonic() < deadline:

        job = get_jobs(
            [job_id]
        )[0]

        if job["status"] in {
            "DONE",
            "FAILED",
        }:

            raise AssertionError(
                "Job reached a terminal state before "
                "failure injection could occur."
            )

        if (
            job["status"] == "RUNNING"
            and job["attempts"] == 1
        ):

            for container_id in container_ids:

                if marker in container_logs(
                    container_id
                ):

                    return container_id

        time.sleep(0.1)

    raise AssertionError(
        "Unable to identify the executing worker."
    )


# ============================================================
# Test 1: Start and scale the worker service
# ============================================================


def test_worker_scaling() -> list[str]:

    print(
        "\n[TEST 1] Worker scaling",
        flush=True,
    )

    compose(
        "up",
        "-d",
        "--no-build",
        "--scale",
        "worker=1",
        "--wait",
        "--wait-timeout",
        str(STARTUP_TIMEOUT),
    )

    wait_for_workers(1)

    print(
        "[PASS] Single worker started"
    )

    compose(
        "up",
        "-d",
        "--no-build",
        "--scale",
        f"worker={WORKER_COUNT}",
        "--wait",
        "--wait-timeout",
        str(STARTUP_TIMEOUT),
    )

    container_ids = wait_for_workers(
        WORKER_COUNT
    )

    assert len(
        set(container_ids)
    ) == WORKER_COUNT

    print(
        f"[PASS] Scaled to {WORKER_COUNT} workers"
    )

    return container_ids


# ============================================================
# Test 2: Distributed workload processing
# ============================================================


def test_distributed_execution(
    container_ids: list[str],
) -> None:

    print(
        "\n[TEST 2] Distributed execution",
        flush=True,
    )

    job_ids = submit_sleep_jobs(
        BATCH_SIZE,
        TASK_DURATION,
    )

    wait_for_completed_jobs(
        job_ids=job_ids,
        expected_attempts=1,
        duration=TASK_DURATION,
    )

    participating_workers = set()

    for container_id in container_ids:

        logs = container_logs(
            container_id
        )

        if any(
            f"executing job {job_id}" in logs
            for job_id in job_ids
        ):

            participating_workers.add(
                container_id
            )

    assert len(
        participating_workers
    ) == WORKER_COUNT, (
        "Not all worker replicas participated "
        "in this workload."
    )

    print(
        f"[PASS] All {BATCH_SIZE} jobs completed"
    )

    print(
        f"[PASS] All {WORKER_COUNT} workers participated"
    )


# ============================================================
# Test 3: Abrupt worker crash and abandoned job recovery
# ============================================================


def test_worker_crash_recovery(
    container_ids: list[str],
) -> None:

    print(
        "\n[TEST 3] Worker crash recovery",
        flush=True,
    )

    job_id = submit_sleep_jobs(
        count=1,
        duration=CRASH_TASK_DURATION,
    )[0]

    print(
        f"Crash test job: {job_id}"
    )

    victim = find_executing_worker(
        job_id,
        container_ids,
    )

    verify_worker_container(
        victim
    )

    print(
        f"Selected worker: {victim[:12]}"
    )

    # Keep the victim stopped throughout recovery
    # so that a surviving worker must execute the retry.

    docker(
        "update",
        "--restart=no",
        victim,
    )

    job = get_jobs(
        [job_id]
    )[0]

    assert job["status"] == "RUNNING"

    assert job["attempts"] == 1

    # Abrupt termination: no graceful worker cleanup.

    docker(
        "kill",
        "--signal=SIGKILL",
        victim,
    )

    assert not container_is_running(
        victim
    )

    print(
        "[PASS] Executing worker terminated"
    )

    # Confirm that other worker containers remain available.

    surviving_workers = [
        container_id
        for container_id in container_ids
        if container_id != victim
    ]

    assert all(
        container_is_running(container_id)
        for container_id in surviving_workers
    )

    completed_job = wait_for_completed_jobs(
        job_ids=[job_id],
        expected_attempts=2,
        duration=CRASH_TASK_DURATION,
    )[0]

    assert completed_job["status"] == "DONE"

    assert not container_is_running(
        victim
    )

    recovered_by_survivor = any(
        f"executing job {job_id}"
        in container_logs(container_id)
        for container_id in surviving_workers
    )

    assert recovered_by_survivor

    print(
        "[PASS] Abandoned job recovered"
    )

    print(
        "[PASS] Job completed on second attempt"
    )

    print(
        "[PASS] Recovery performed by surviving worker"
    )

    # Restore the original restart policy.

    docker(
        "update",
        "--restart=unless-stopped",
        victim,
    )

    docker(
        "start",
        victim,
    )

    wait_for_workers(
        WORKER_COUNT
    )

    print(
        "[PASS] Worker container restored"
    )


# ============================================================
# Test 4: Scale down and verify continued processing
# ============================================================


def test_scale_down() -> None:

    print(
        "\n[TEST 4] Worker scale-down",
        flush=True,
    )

    compose(
        "up",
        "-d",
        "--no-build",
        "--scale",
        "worker=2",
        "--wait",
        "--wait-timeout",
        str(STARTUP_TIMEOUT),
    )

    wait_for_workers(2)

    print(
        "[PASS] Scaled down to two workers"
    )

    job_ids = submit_sleep_jobs(
        count=2,
        duration=1,
    )

    wait_for_completed_jobs(
        job_ids=job_ids,
        expected_attempts=1,
        duration=1,
    )

    print(
        "[PASS] Job processing remains operational"
    )


# ============================================================
# Final system verification
# ============================================================


def verify_final_statistics() -> None:

    response = api_batch(
        [
            {
                "method": "GET",
                "path": "/stats",
            }
        ]
    )[0]

    assert response["status_code"] == 200

    stats = response["body"]

    expected_total = (
        BATCH_SIZE
        + 1
        + 2
    )

    assert stats == {
        "pending": 0,
        "running": 0,
        "done": expected_total,
        "failed": 0,
        "total": expected_total,
    }, stats

    print(
        "\nFinal job statistics:"
    )

    print(
        json.dumps(
            stats,
            indent=4,
        )
    )


# ============================================================
# Main execution
# ============================================================


def main() -> int:

    print(
        "=" * 60
    )

    print(
        "DISTRIBUTED TASK QUEUE - CONTAINER SCALING VALIDATION"
    )

    print(
        "=" * 60
    )

    print(
        f"Isolated Compose project: {TEST_PROJECT}",
        flush=True,
    )

    exit_code = 1

    try:

        container_ids = test_worker_scaling()

        test_distributed_execution(
            container_ids
        )

        test_worker_crash_recovery(
            container_ids
        )

        test_scale_down()

        verify_final_statistics()

        print(
            "\nCONTAINER SCALING VALIDATION PASSED"
        )

        exit_code = 0

    except Exception as error:

        print(
            f"\n[FAIL] {error}",
            file=sys.stderr,
        )

        try:

            print(
                compose(
                    "logs",
                    "--tail=50",
                    timeout=30,
                )
            )

        except Exception:

            pass

    finally:

        print(
            "\nRemoving isolated test environment...",
            flush=True,
        )

        try:

            compose(
                "down",
                "-v",
                timeout=120,
            )

            print(
                "[PASS] Isolated test environment removed"
            )

        except Exception as error:

            print(
                f"Cleanup failed: {error}",
                file=sys.stderr,
            )

            print(
                "Manual cleanup command:\n"
                f"docker compose -p {TEST_PROJECT} down -v"
            )

            exit_code = 1

    return exit_code


if __name__ == "__main__":

    sys.exit(
        main()
    )
