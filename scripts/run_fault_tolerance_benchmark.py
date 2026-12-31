from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import time

from datetime import datetime, timezone

from pathlib import Path

from run_benchmark import (
    PROJECT_ROOT,
    TEST_PROJECT,
    compose,
    run_command,
    validate_test_isolation,
    start_deployment,
    collect_environment_metadata,
)


# ==========================================================
# PROJECT CONFIGURATION
# ==========================================================

FAULT_BENCHMARK_ROOT = (
    PROJECT_ROOT
    / "artifacts"
    / "benchmarks"
    / "fault_tolerance"
)


# ==========================================================
# GENERAL UTILITIES
# ==========================================================

def require(
    condition: bool,
    message: str,
) -> None:

    if not condition:

        raise AssertionError(message)


def print_section(title: str) -> None:

    print("\n" + "=" * 65)

    print(title)

    print("=" * 65, flush=True)


def passed(message: str) -> None:

    print(
        f"[PASS] {message}",
        flush=True,
    )


def elapsed_ms(
    start: float,
    end: float,
) -> float:

    return round(
        (end - start) * 1000,
        3,
    )


# ==========================================================
# API CLIENT
# ==========================================================

_API_CLIENT_CODE = r"""
import json
import sys
import urllib.request

request_data = json.loads(sys.argv[1])

headers = {}

body = request_data.get("body")

if body is not None:

    body = json.dumps(body).encode("utf-8")

    headers["Content-Type"] = "application/json"

request = urllib.request.Request(
    url=(
        "http://127.0.0.1:8000"
        + request_data["path"]
    ),
    data=body,
    headers=headers,
    method=request_data["method"],
)

with urllib.request.urlopen(
    request,
    timeout=10,
) as response:

    result = {
        "status": response.status,
        "body": json.loads(response.read()),
    }

print(json.dumps(result))
"""


def api_request(
    method: str,
    path: str,
    *,
    expected_status: int,
    body: dict | None = None,
) -> dict:

    request_data = {
        "method": method,
        "path": path,
        "body": body,
    }

    response = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        _API_CLIENT_CODE,
        json.dumps(request_data),
        capture=True,
        timeout=30,
    )

    result = json.loads(
        response.stdout
    )

    require(
        result["status"] == expected_status,
        (
            f"{method} {path}: "
            f"unexpected HTTP status "
            f"{result['status']}."
        ),
    )

    return result["body"]


def submit_job(
    task_type: str,
    data: dict,
) -> str:

    job = api_request(
        "POST",
        "/jobs",
        expected_status=202,
        body={
            "type": task_type,
            "data": data,
        },
    )

    job_id = (
        job.get("id")
        or job.get("job_id")
    )

    require(
        bool(job_id),
        "Job ID is missing.",
    )

    return str(job_id)


def get_job(job_id: str) -> dict:

    return api_request(
        "GET",
        f"/jobs/{job_id}",
        expected_status=200,
    )


# ==========================================================
# INTERNAL JOB AND HEARTBEAT INSPECTION
# ==========================================================

_REDIS_SNAPSHOT_CODE = r"""
import json
import sys

from redis import Redis

from common.config import get_settings

from common.constants import (
    job_key,
    worker_heartbeat_key,
)

job_id = sys.argv[1]

tracked_worker_id = sys.argv[2] or None

settings = get_settings()

client = Redis.from_url(
    str(settings.redis_url),
    decode_responses=True,
)

try:

    record = client.hgetall(
        job_key(job_id)
    )

    if not record:

        raise RuntimeError(
            "Job record does not exist."
        )

    worker_id = (
        record.get("worker_id") or None
    )

    heartbeat_worker_id = (
        tracked_worker_id or worker_id
    )

    heartbeat_ttl_ms = None

    if heartbeat_worker_id:

        heartbeat_ttl_ms = client.pttl(
            worker_heartbeat_key(
                heartbeat_worker_id
            )
        )

    print(
        json.dumps(
            {
                "status": record.get("status"),

                "attempts": int(
                    record.get("attempts", 0)
                ),

                "worker_id": worker_id,

                "has_claim_token": bool(
                    record.get("claim_token")
                ),

                "heartbeat_ttl_ms": heartbeat_ttl_ms,
            }
        )
    )

finally:

    client.close()
"""


def get_job_snapshot(
    job_id: str,
    tracked_worker_id: str | None = None,
) -> dict:

    response = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        _REDIS_SNAPSHOT_CODE,
        job_id,
        tracked_worker_id or "",
        capture=True,
        timeout=30,
    )

    return json.loads(
        response.stdout
    )


# ==========================================================
# EFFECTIVE FAULT-TOLERANCE CONFIGURATION
# ==========================================================

def collect_fault_configuration() -> dict:

    configuration_code = r"""
import json

from common.config import get_settings

settings = get_settings().model_dump(
    mode="json"
)

keywords = (
    "heartbeat",
    "reaper",
    "retry",
    "scheduler",
    "max_attempts",
)

selected = {
    key: value

    for key, value in settings.items()

    if any(
        keyword in key.lower()
        for keyword in keywords
    )

    and isinstance(
        value,
        (int, float, bool),
    )
}

print(json.dumps(selected))
"""

    response = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        configuration_code,
        capture=True,
    )

    return json.loads(
        response.stdout
    )


# ==========================================================
# JOB STATE WAITING
# ==========================================================

def wait_for_state(
    job_id: str,
    expected_status: str,
    expected_attempts: int,
    *,
    poll_interval: float,
    timeout: float,
) -> tuple[dict, float]:

    deadline = (
        time.perf_counter() + timeout
    )

    last_snapshot = {}

    while time.perf_counter() < deadline:

        last_snapshot = get_job_snapshot(
            job_id
        )

        observed_at = time.perf_counter()

        if (
            last_snapshot["status"] == expected_status

            and last_snapshot["attempts"]
            == expected_attempts
        ):

            return (
                last_snapshot,
                observed_at,
            )

        if last_snapshot["status"] in (
            "DONE",
            "FAILED",
        ):

            raise RuntimeError(
                f"Unexpected terminal state: "
                f"{last_snapshot}."
            )

        time.sleep(
            poll_interval
        )

    raise TimeoutError(
        f"Job did not reach {expected_status} "
        f"with {expected_attempts} attempts. "
        f"Last snapshot: {last_snapshot}"
    )


# ==========================================================
# WORKER CONTAINER UTILITIES
# ==========================================================

def get_worker_container_id() -> str:

    response = compose(
        "ps",
        "--status",
        "running",
        "-q",
        "worker",
        capture=True,
    )

    container_ids = (
        response.stdout.strip().splitlines()
    )

    require(
        len(container_ids) == 1,
        "Expected exactly one running worker.",
    )

    return container_ids[0]


def inspect_container(
    container_id: str,
) -> dict:

    response = run_command(
        [
            "docker",
            "inspect",
            container_id,
        ],
        capture=True,
    )

    return json.loads(
        response.stdout
    )[0]


def verify_worker_container(
    container_id: str,
) -> None:

    details = inspect_container(
        container_id
    )

    labels = details["Config"]["Labels"]

    require(
        labels.get(
            "com.docker.compose.project"
        ) == TEST_PROJECT,

        "Refusing to terminate a non-test container.",
    )

    require(
        labels.get(
            "com.docker.compose.service"
        ) == "worker",

        "Refusing to terminate a non-worker container.",
    )

    require(
        details["State"]["Running"],

        "Selected worker container is not running.",
    )


# ==========================================================
# SERVER EXECUTION TIMING
# ==========================================================

def server_execution_duration(
    job: dict,
) -> float | None:

    started_at = job.get(
        "started_at"
    )

    completed_at = (
        job.get("completed_at")
        or job.get("finished_at")
    )

    if not started_at or not completed_at:

        return None

    try:

        started = datetime.fromisoformat(
            started_at
        )

        completed = datetime.fromisoformat(
            completed_at
        )

        duration = (
            completed - started
        ).total_seconds() * 1000

        if duration < 0:

            return None

        return round(
            duration,
            3,
        )

    except (TypeError, ValueError):

        return None


# ==========================================================
# WORKER CRASH RECOVERY BENCHMARK
# ==========================================================

def benchmark_worker_crash(
    trial: int,
    args: argparse.Namespace,
) -> dict:

    print_section(
        f"WORKER CRASH RECOVERY - TRIAL {trial}"
    )

    submission_started_at = (
        time.perf_counter()
    )

    job_id = submit_job(
        "sleep",
        {
            "seconds": args.sleep_seconds,
        },
    )

    running_job, _ = wait_for_state(
        job_id,
        "RUNNING",
        1,
        poll_interval=args.poll_interval,
        timeout=args.recovery_timeout,
    )

    original_worker_id = running_job.get(
        "worker_id"
    )

    require(
        bool(original_worker_id),
        "Running job has no worker owner.",
    )

    require(
        running_job["has_claim_token"],
        "Running job has no claim token.",
    )

    passed(
        "Job claimed by original worker"
    )

    worker_container_id = (
        get_worker_container_id()
    )

    verify_worker_container(
        worker_container_id
    )

    # Disable automatic restart so that heartbeat expiry
    # and reaper recovery can be measured independently.

    run_command(
        [
            "docker",
            "update",
            "--restart=no",
            worker_container_id,
        ]
    )

    before_crash = get_job_snapshot(
        job_id,
        original_worker_id,
    )

    require(
        before_crash["status"] == "RUNNING",
        "Job finished before failure injection.",
    )

    require(
        before_crash["worker_id"] == original_worker_id,
        "Job ownership changed before failure injection.",
    )

    require(
        before_crash["heartbeat_ttl_ms"] is not None
        and before_crash["heartbeat_ttl_ms"] > 0,

        "Worker heartbeat is not active before failure.",
    )

    heartbeat_ttl_before_crash = (
        before_crash["heartbeat_ttl_ms"]
    )

    kill_requested_at = time.perf_counter()

    run_command(
        [
            "docker",
            "kill",
            "--signal=SIGKILL",
            worker_container_id,
        ]
    )

    kill_acknowledged_at = time.perf_counter()

    require(
        not inspect_container(
            worker_container_id
        )["State"]["Running"],

        "Original worker did not terminate.",
    )

    passed(
        "Worker forcibly terminated"
    )

    heartbeat_expired_at = None

    recovered_at = None

    deadline = (
        time.perf_counter()
        + args.recovery_timeout
    )

    # ------------------------------------------------------
    # OBSERVE HEARTBEAT EXPIRATION AND REAPER RECOVERY
    # ------------------------------------------------------

    while time.perf_counter() < deadline:

        snapshot = get_job_snapshot(
            job_id,
            original_worker_id,
        )

        observed_at = time.perf_counter()

        if (
            heartbeat_expired_at is None

            and snapshot["heartbeat_ttl_ms"] == -2
        ):

            heartbeat_expired_at = observed_at

            passed(
                "Original worker heartbeat expired"
            )

        if (
            recovered_at is None

            and snapshot["status"] == "PENDING"

            and snapshot["attempts"] == 1
        ):

            recovered_at = observed_at

            passed(
                "Reaper recovered interrupted job"
            )

        if (
            heartbeat_expired_at is not None

            and recovered_at is not None
        ):

            break

        require(
            snapshot["status"] not in ("DONE", "FAILED"),

            "Job became terminal before replacement worker.",
        )

        time.sleep(
            args.poll_interval
        )

    require(
        heartbeat_expired_at is not None,

        "Original worker heartbeat did not expire.",
    )

    require(
        recovered_at is not None,

        "Job was not recovered before timeout.",
    )

    # ------------------------------------------------------
    # START REPLACEMENT WORKER
    # ------------------------------------------------------

    replacement_started_at = (
        time.perf_counter()
    )

    compose(
        "up",
        "-d",
        "--no-deps",
        "--no-build",
        "--force-recreate",
        "worker",
    )

    replacement_container_id = (
        get_worker_container_id()
    )

    require(
        replacement_container_id
        != worker_container_id,

        "Replacement worker reused original container.",
    )

    passed(
        "Replacement worker container created"
    )

    reclaimed_job, reclaimed_at = wait_for_state(
        job_id,
        "RUNNING",
        2,
        poll_interval=args.poll_interval,
        timeout=args.recovery_timeout,
    )

    require(
        reclaimed_job.get("worker_id") is not None,

        "Reclaimed job has no worker owner.",
    )

    require(
        reclaimed_job["worker_id"] != original_worker_id,

        "Replacement worker reused original worker ID.",
    )

    require(
        reclaimed_job["has_claim_token"],

        "Replacement worker has no claim token.",
    )

    passed(
        "Recovered job claimed by replacement worker"
    )

    _, completed_at = wait_for_state(
        job_id,
        "DONE",
        2,
        poll_interval=args.poll_interval,
        timeout=args.recovery_timeout,
    )

    completed_job = get_job(
        job_id
    )

    require(
        completed_job["result"] == {
            "slept_seconds": float(
                args.sleep_seconds
            )
        },

        "Recovered job returned incorrect result.",
    )

    passed(
        "Recovered job completed successfully"
    )

    metrics = {
        "trial": trial,

        "job_id": job_id,

        "status": "DONE",

        "attempts": completed_job["attempts"],

        "success": True,

        "heartbeat_ttl_before_crash_ms": (
            heartbeat_ttl_before_crash
        ),

        "kill_command_ms": elapsed_ms(
            kill_requested_at,
            kill_acknowledged_at,
        ),

        "heartbeat_expiration_ms": elapsed_ms(
            kill_acknowledged_at,
            heartbeat_expired_at,
        ),

        "job_recovery_ms": elapsed_ms(
            kill_acknowledged_at,
            recovered_at,
        ),

        "heartbeat_to_pending_observed_ms": elapsed_ms(
            heartbeat_expired_at,
            recovered_at,
        ),

        "replacement_start_to_claim_ms": elapsed_ms(
            replacement_started_at,
            reclaimed_at,
        ),

        "observed_reexecution_ms": elapsed_ms(
            reclaimed_at,
            completed_at,
        ),

        "server_reexecution_ms": (
            server_execution_duration(
                completed_job
            )
        ),

        "crash_to_completion_ms": elapsed_ms(
            kill_acknowledged_at,
            completed_at,
        ),

        "submission_to_completion_ms": elapsed_ms(
            submission_started_at,
            completed_at,
        ),
    }

    print(
        json.dumps(
            metrics,
            indent=4,
        )
    )

    return metrics


# ==========================================================
# AUTOMATIC RETRY BENCHMARK
# ==========================================================

def benchmark_retry_exhaustion(
    trial: int,
    args: argparse.Namespace,
) -> tuple[dict, list[dict]]:

    print_section(
        f"RETRY EXHAUSTION - TRIAL {trial}"
    )

    started_at = time.perf_counter()

    job_id = submit_job(
        "fail",
        {},
    )

    deadline = (
        started_at
        + args.recovery_timeout
    )

    attempt_observations = {}

    pending_observations = {}

    terminal_snapshot = None

    terminal_at = None

    while time.perf_counter() < deadline:

        snapshot = get_job_snapshot(
            job_id
        )

        observed_at = time.perf_counter()

        attempts = snapshot["attempts"]

        status = snapshot["status"]

        if attempts > 0:

            attempt_observations.setdefault(
                attempts,
                observed_at,
            )

        if (
            status == "PENDING"

            and attempts > 0
        ):

            pending_observations.setdefault(
                attempts,
                observed_at,
            )

        if status in (
            "DONE",
            "FAILED",
        ):

            terminal_snapshot = snapshot

            terminal_at = observed_at

            break

        time.sleep(
            args.poll_interval
        )

    require(
        terminal_snapshot is not None,

        "Retry workload did not reach terminal state.",
    )

    require(
        terminal_snapshot["status"] == "FAILED",

        "Intentional failing job did not reach FAILED.",
    )

    require(
        terminal_snapshot["attempts"]
        == args.expected_attempts,

        (
            f"Expected {args.expected_attempts} attempts, "
            f"received {terminal_snapshot['attempts']}."
        ),
    )

    retry_intervals = []

    # Measure the observed interval between a retry
    # becoming pending and the next attempt being observed.

    for attempt in range(
        1,
        args.expected_attempts,
    ):

        pending_at = pending_observations.get(
            attempt
        )

        next_attempt_at = (
            attempt_observations.get(
                attempt + 1
            )
        )

        observed_wait_ms = None

        if (
            pending_at is not None

            and next_attempt_at is not None

            and next_attempt_at >= pending_at
        ):

            observed_wait_ms = elapsed_ms(
                pending_at,
                next_attempt_at,
            )

        retry_intervals.append(
            {
                "trial": trial,

                "job_id": job_id,

                "previous_attempt": attempt,

                "next_attempt": attempt + 1,

                "observed_retry_wait_ms": (
                    observed_wait_ms
                ),
            }
        )

    metrics = {
        "trial": trial,

        "job_id": job_id,

        "status": terminal_snapshot["status"],

        "attempts": terminal_snapshot["attempts"],

        "success": True,

        "retry_exhaustion_ms": elapsed_ms(
            started_at,
            terminal_at,
        ),

        "observed_retry_intervals": sum(
            interval["observed_retry_wait_ms"]
            is not None

            for interval in retry_intervals
        ),
    }

    passed(
        f"Retry limit exhausted after "
        f"{terminal_snapshot['attempts']} attempts"
    )

    print(
        json.dumps(
            metrics,
            indent=4,
        )
    )

    return (
        metrics,
        retry_intervals,
    )


# ==========================================================
# METRIC AGGREGATION
# ==========================================================

def summarize(
    values: list[float | None],
) -> dict:

    available = [
        value

        for value in values

        if value is not None
    ]

    if not available:

        return {
            "count": 0,
            "min_ms": None,
            "max_ms": None,
            "mean_ms": None,
            "median_ms": None,
        }

    return {
        "count": len(available),

        "min_ms": round(
            min(available),
            3,
        ),

        "max_ms": round(
            max(available),
            3,
        ),

        "mean_ms": round(
            statistics.mean(available),
            3,
        ),

        "median_ms": round(
            statistics.median(available),
            3,
        ),
    }


def generate_summary(
    crash_trials: list[dict],
    retry_trials: list[dict],
    retry_intervals: list[dict],
) -> dict:

    crash_metric_names = (
        "kill_command_ms",

        "heartbeat_expiration_ms",

        "job_recovery_ms",

        "heartbeat_to_pending_observed_ms",

        "replacement_start_to_claim_ms",

        "observed_reexecution_ms",

        "server_reexecution_ms",

        "crash_to_completion_ms",

        "submission_to_completion_ms",
    )

    crash_summary = {
        name: summarize(
            [
                trial.get(name)

                for trial in crash_trials
            ]
        )

        for name in crash_metric_names
    }

    retry_summary = summarize(
        [
            trial["retry_exhaustion_ms"]

            for trial in retry_trials
        ]
    )

    retry_wait_summary = {}

    attempt_numbers = sorted(
        {
            interval["previous_attempt"]

            for interval in retry_intervals
        }
    )

    for attempt in attempt_numbers:

        retry_wait_summary[
            f"attempt_{attempt}_to_{attempt + 1}"
        ] = summarize(
            [
                interval["observed_retry_wait_ms"]

                for interval in retry_intervals

                if interval["previous_attempt"]
                == attempt
            ]
        )

    successful_crash_trials = sum(
        trial["success"]

        for trial in crash_trials
    )

    successful_retry_trials = sum(
        trial["success"]

        for trial in retry_trials
    )

    return {
        "crash_trials": len(crash_trials),

        "successful_recoveries": (
            successful_crash_trials
        ),

        "recovery_success_rate_percent": (
            successful_crash_trials
            / len(crash_trials)
            * 100

            if crash_trials

            else None
        ),

        "retry_trials": len(retry_trials),

        "successful_retry_validations": (
            successful_retry_trials
        ),

        "retry_validation_success_rate_percent": (
            successful_retry_trials
            / len(retry_trials)
            * 100

            if retry_trials

            else None
        ),

        "crash_recovery_metrics": crash_summary,

        "retry_exhaustion_metrics": retry_summary,

        "retry_wait_metrics": retry_wait_summary,
    }


# ==========================================================
# REPORT GENERATION
# ==========================================================

def write_csv(
    path: Path,
    rows: list[dict],
) -> None:

    if not rows:

        return

    with path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as output_file:

        writer = csv.DictWriter(
            output_file,
            fieldnames=list(
                rows[0].keys()
            ),
        )

        writer.writeheader()

        writer.writerows(rows)


def save_reports(
    report: dict,
    directory: Path,
) -> None:

    (
        directory / "report.json"
    ).write_text(
        json.dumps(
            report,
            indent=4,
        ),
        encoding="utf-8",
    )

    write_csv(
        directory / "crash_trials.csv",
        report["crash_trials"],
    )

    write_csv(
        directory / "retry_trials.csv",
        report["retry_trials"],
    )

    write_csv(
        directory / "retry_intervals.csv",
        report["retry_intervals"],
    )


# ==========================================================
# TERMINAL SUMMARY
# ==========================================================

def print_summary(summary: dict) -> None:

    print_section(
        "DISTRIBUTED TASK QUEUE - FAULT BENCHMARK SUMMARY"
    )

    print(
        f"Worker crash trials   : "
        f"{summary['crash_trials']}"
    )

    print(
        f"Successful recoveries : "
        f"{summary['successful_recoveries']}"
    )

    print(
        f"Recovery success rate : "
        f"{summary['recovery_success_rate_percent']:.2f}%"
    )

    print(
        f"Retry trials          : "
        f"{summary['retry_trials']}"
    )

    print(
        f"Successful retries    : "
        f"{summary['successful_retry_validations']}"
    )

    print("\nCRASH RECOVERY TIMINGS")

    for name, metrics in summary[
        "crash_recovery_metrics"
    ].items():

        median_value = metrics["median_ms"]

        if median_value is None:

            print(f"{name:<42}: N/A")

        else:

            print(
                f"{name:<42}: "
                f"{median_value:.3f} ms"
            )

    print("\nRETRY EXHAUSTION TIMINGS")

    retry_metrics = summary[
        "retry_exhaustion_metrics"
    ]

    print(
        f"Median retry exhaustion : "
        f"{retry_metrics['median_ms']:.3f} ms"
    )

    print("\nOBSERVED RETRY WAIT TIMES")

    for name, metrics in summary[
        "retry_wait_metrics"
    ].items():

        median_value = metrics["median_ms"]

        if median_value is None:

            print(f"{name:<25}: N/A")

        else:

            print(
                f"{name:<25}: "
                f"{median_value:.3f} ms"
            )


# ==========================================================
# COMMAND-LINE CONFIGURATION
# ==========================================================

def parse_arguments() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Distributed Task Queue fault-tolerance benchmark"
        )
    )

    parser.add_argument(
        "--trials",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=10.0,
    )

    parser.add_argument(
        "--expected-attempts",
        type=int,
        default=3,
    )

    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.1,
    )

    parser.add_argument(
        "--recovery-timeout",
        type=float,
        default=180.0,
    )

    parser.add_argument(
        "--reuse-image",
        action="store_true",
    )

    args = parser.parse_args()

    if args.trials < 1:

        parser.error(
            "trials must be positive."
        )

    if args.expected_attempts < 2:

        parser.error(
            "expected-attempts must be at least 2."
        )

    for parameter in (
        "sleep_seconds",
        "poll_interval",
        "recovery_timeout",
    ):

        value = getattr(args, parameter)

        if (
            not math.isfinite(value)
            or value <= 0
        ):

            parser.error(
                f"{parameter} must be finite and positive."
            )

    if args.sleep_seconds < 5:

        parser.error(
            "Crash workload must last at least 5 seconds "
            "to allow failure injection."
        )

    return args


# ==========================================================
# MAIN ENTRY POINT
# ==========================================================

def main() -> int:

    args = parse_arguments()

    timestamp = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    report_directory = (
        FAULT_BENCHMARK_ROOT / timestamp
    )

    report_directory.mkdir(
        parents=True,
        exist_ok=False,
    )

    report = {
        "status": "RUNNING",

        "configuration": vars(args),

        "environment": None,

        "fault_configuration": None,

        "crash_trials": [],

        "retry_trials": [],

        "retry_intervals": [],
    }

    cleanup_allowed = False

    success = False

    cleanup_success = False

    current_trial = None

    current_stage = "startup"

    try:

        print_section(
            "DISTRIBUTED TASK QUEUE - FAULT BENCHMARK"
        )

        print(
            f"Benchmark project: {TEST_PROJECT}"
        )

        configuration = (
            validate_test_isolation()
        )

        cleanup_allowed = True

        start_deployment(
            workers=1,
            reuse_image=args.reuse_image,
        )

        report["environment"] = (
            collect_environment_metadata(
                configuration,
                workers=1,
            )
        )

        report["fault_configuration"] = (
            collect_fault_configuration()
        )

        print(
            "\nEffective fault-tolerance configuration:"
        )

        print(
            json.dumps(
                report["fault_configuration"],
                indent=4,
            )
        )

        save_reports(
            report,
            report_directory,
        )

        for trial in range(
            1,
            args.trials + 1,
        ):

            current_trial = trial

            current_stage = "worker_crash"

            crash_metrics = benchmark_worker_crash(
                trial,
                args,
            )

            report["crash_trials"].append(
                crash_metrics
            )

            save_reports(
                report,
                report_directory,
            )

            current_stage = "retry_exhaustion"

            (
                retry_metrics,
                retry_intervals,
            ) = benchmark_retry_exhaustion(
                trial,
                args,
            )

            report["retry_trials"].append(
                retry_metrics
            )

            report["retry_intervals"].extend(
                retry_intervals
            )

            save_reports(
                report,
                report_directory,
            )

        current_stage = "final_consistency"

        final_stats = api_request(
            "GET",
            "/stats",
            expected_status=200,
        )

        require(
            final_stats["pending"] == 0,

            "Pending jobs remain."
        )

        require(
            final_stats["running"] == 0,

            "Running jobs remain."
        )

        require(
            final_stats["done"] == args.trials,

            "Unexpected successful job count."
        )

        require(
            final_stats["failed"] == args.trials,

            "Unexpected failed job count."
        )

        require(
            final_stats["total"] == args.trials * 2,

            "Unexpected total job count."
        )

        report["final_queue_stats"] = (
            final_stats
        )

        passed(
            "Final queue consistency verified"
        )

        report["summary"] = generate_summary(
            report["crash_trials"],
            report["retry_trials"],
            report["retry_intervals"],
        )

        success = True

    except (Exception, KeyboardInterrupt) as error:

        report["error"] = (
            f"{type(error).__name__}: {error}"
        )

        report["failed_stage"] = current_stage

        report["failed_trial"] = current_trial

        print_section(
            "FAULT BENCHMARK FAILED"
        )

        print(
            report["error"]
        )

    finally:

        if cleanup_allowed:

            print_section(
                "CLEANUP BENCHMARK ENVIRONMENT"
            )

            try:

                cleanup = compose(
                    "down",
                    "--volumes",
                    "--remove-orphans",
                    check=False,
                )

                cleanup_success = (
                    cleanup.returncode == 0
                )

            except Exception as error:

                report["cleanup_error"] = (
                    str(error)
                )

    report["cleanup_success"] = (
        cleanup_success
    )

    report["status"] = (
        "PASSED"
        if success and cleanup_success
        else "FAILED"
    )

    save_reports(
        report,
        report_directory,
    )

    if report["status"] == "PASSED":

        print_summary(
            report["summary"]
        )

        print(
            f"\nReports directory: {report_directory}"
        )

        print_section(
            "FAULT-TOLERANCE BENCHMARK PASSED"
        )

        return 0

    print(
        f"\nPartial reports: {report_directory}"
    )

    return 1


if __name__ == "__main__":

    raise SystemExit(main())