from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import subprocess

from datetime import datetime, timezone

from pathlib import Path

from uuid import uuid4


# ==========================================================
# PROJECT CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(
    __file__
).resolve().parents[1]

COMPOSE_FILE = (
    PROJECT_ROOT / "compose.yaml"
)

CLIENT_FILE = (
    PROJECT_ROOT / "benchmarks" / "client.py"
)

ARTIFACTS_ROOT = (
    PROJECT_ROOT / "artifacts" / "benchmarks"
)

TEST_PROJECT = (
    f"dtq-benchmark-{uuid4().hex[:12]}"
)


# ==========================================================
# DOCKER COMMAND UTILITIES
# ==========================================================

def run_command(
    command: list[str],
    *,
    capture: bool = False,
    check: bool = True,
    timeout: float | None = 180,
) -> subprocess.CompletedProcess[str]:

    return subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        text=True,
        capture_output=capture,
        check=check,
        timeout=timeout,
    )


def compose(
    *arguments: str,
    capture: bool = False,
    check: bool = True,
    timeout: float | None = 180,
) -> subprocess.CompletedProcess[str]:

    return run_command(
        [
            "docker",
            "compose",
            "-p",
            TEST_PROJECT,
            "-f",
            str(COMPOSE_FILE),
            *arguments,
        ],
        capture=capture,
        check=check,
        timeout=timeout,
    )


def print_section(title: str) -> None:

    print("\n" + "=" * 60)

    print(title)

    print("=" * 60, flush=True)


# ==========================================================
# ISOLATION VALIDATION
# ==========================================================

def validate_test_isolation() -> dict:

    configuration = json.loads(
        compose(
            "config",
            "--format",
            "json",
            capture=True,
        ).stdout
    )

    if configuration["name"] != TEST_PROJECT:

        raise RuntimeError(
            "Unexpected Compose project name."
        )

    for resource_type in (
        "volumes",
        "networks",
    ):

        resources = configuration.get(
            resource_type,
            {},
        )

        for resource in resources.values():

            if resource.get("external", False):

                raise RuntimeError(
                    f"External {resource_type} detected."
                )

            if not resource.get(
                "name",
                "",
            ).startswith(
                f"{TEST_PROJECT}_"
            ):

                raise RuntimeError(
                    f"Non-isolated {resource_type} detected."
                )

    for service_name, service in configuration[
        "services"
    ].items():

        if service.get("container_name"):

            raise RuntimeError(
                f"Fixed container name detected: "
                f"{service_name}"
            )

        for mount in service.get(
            "volumes",
            [],
        ):

            if mount.get("type") == "bind":

                raise RuntimeError(
                    "Host bind mounts are not allowed "
                    "in the benchmark deployment."
                )

    print(
        "[PASS] Benchmark project isolation verified",
        flush=True,
    )

    return configuration


# ==========================================================
# BENCHMARK ENVIRONMENT METADATA
# ==========================================================

def collect_environment_metadata(
    configuration: dict,
    workers: int,
) -> dict:

    git_commit = run_command(
        [
            "git",
            "rev-parse",
            "HEAD",
        ],
        capture=True,
    ).stdout.strip()

    git_status = run_command(
        [
            "git",
            "status",
            "--porcelain",
        ],
        capture=True,
    ).stdout.strip()

    docker_resources = run_command(
        [
            "docker",
            "info",
            "--format",
            "{{.NCPU}} {{.MemTotal}}",
        ],
        capture=True,
    ).stdout.strip().split()

    api_image = configuration[
        "services"
    ]["api"]["image"]

    api_image_id = run_command(
        [
            "docker",
            "image",
            "inspect",
            api_image,
            "--format",
            "{{.Id}}",
        ],
        capture=True,
    ).stdout.strip()

    redis_version = compose(
        "exec",
        "-T",
        "redis",
        "redis-server",
        "--version",
        capture=True,
    ).stdout.strip()

    python_version = compose(
        "exec",
        "-T",
        "api",
        "python",
        "--version",
        capture=True,
    ).stdout.strip()

    return {
        "git_commit": git_commit,

        "git_working_tree_dirty": bool(
            git_status
        ),

        "compose_project": TEST_PROJECT,

        "compose_file": COMPOSE_FILE.name,

        "worker_count": workers,

        "host_platform": platform.platform(),

        "host_architecture": platform.machine(),

        "docker_cpu_count": int(
            docker_resources[0]
        ),

        "docker_memory_bytes": int(
            docker_resources[1]
        ),

        "api_image": api_image,

        "api_image_id": api_image_id,

        "redis_version": redis_version,

        "container_python_version": python_version,
    }


# ==========================================================
# START BENCHMARK DEPLOYMENT
# ==========================================================

def start_deployment(
    workers: int,
    reuse_image: bool,
) -> None:

    if not reuse_image:

        print_section("BUILD APPLICATION IMAGE")

        compose(
            "build",
            "api",
            timeout=600,
        )

    print_section(
        f"START DEPLOYMENT WITH {workers} WORKER(S)"
    )

    compose(
        "up",
        "-d",
        "--no-build",
        "--scale",
        f"worker={workers}",
        "--wait",
        "--wait-timeout",
        "90",
    )

    result = compose(
        "ps",
        "--status",
        "running",
        "-q",
        "worker",
        capture=True,
    )

    running_workers = (
        result.stdout.strip().splitlines()
    )

    if len(running_workers) != workers:

        raise RuntimeError(
            f"Expected {workers} workers, "
            f"found {len(running_workers)}."
        )

    print(
        f"[PASS] {workers} worker(s) running",
        flush=True,
    )


# ==========================================================
# EXECUTE BENCHMARK CLIENT CONTAINER
# ==========================================================

def execute_benchmark_client(
    args: argparse.Namespace,
) -> tuple[dict, int]:

    client_source = CLIENT_FILE.read_text(
        encoding="utf-8"
    )

    command = [
        "docker",
        "compose",
        "-p",
        TEST_PROJECT,
        "-f",
        str(COMPOSE_FILE),

        "run",
        "--rm",
        "--no-deps",
        "-T",

        "api",

        "python",
        "-u",
        "-",

        "--base-url",
        "http://api:8000",

        "--jobs",
        str(args.jobs),

        "--warmup",
        str(args.warmup),

        "--concurrency",
        str(args.concurrency),

        "--sleep-seconds",
        str(args.sleep_seconds),

        "--poll-interval",
        str(args.poll_interval),

        "--job-timeout",
        str(args.job_timeout),
    ]

    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        input=client_source,
        stdout=subprocess.PIPE,
        text=True,
    )

    if not result.stdout.strip():

        raise RuntimeError(
            "Benchmark client did not produce a report."
        )

    report = json.loads(
        result.stdout
    )

    return report, result.returncode


# ==========================================================
# REPORT GENERATION
# ==========================================================

def save_reports(
    report: dict,
    workers: int,
) -> Path:

    timestamp = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    report_directory = (
        ARTIFACTS_ROOT
        / f"{timestamp}-workers-{workers}"
    )

    report_directory.mkdir(
        parents=True,
        exist_ok=False,
    )

    report_path = (
        report_directory / "report.json"
    )

    report_path.write_text(
        json.dumps(
            report,
            indent=4,
        ),
        encoding="utf-8",
    )

    samples = report.get(
        "samples",
        [],
    )

    if samples:

        csv_path = (
            report_directory / "jobs.csv"
        )

        with csv_path.open(
            "w",
            newline="",
            encoding="utf-8",
        ) as output_file:

            writer = csv.DictWriter(
                output_file,
                fieldnames=list(
                    samples[0].keys()
                ),
            )

            writer.writeheader()

            writer.writerows(samples)

    return report_directory


# ==========================================================
# TERMINAL SUMMARY
# ==========================================================

def print_latency_summary(
    title: str,
    metrics: dict,
) -> None:

    print(f"\n{title}")

    for key in (
        "count",
        "min_ms",
        "max_ms",
        "mean_ms",
        "p50_ms",
        "p95_ms",
        "p99_ms",
    ):

        value = metrics.get(key)

        if value is None:

            formatted_value = "N/A"

        elif key == "count":

            formatted_value = str(value)

        else:

            formatted_value = f"{value:.3f} ms"

        print(
            f"{key:<12}: {formatted_value}"
        )


def print_benchmark_summary(
    report: dict,
    report_directory: Path,
) -> None:

    print_section(
        "DISTRIBUTED TASK QUEUE - BENCHMARK SUMMARY"
    )

    configuration = report["configuration"]

    summary = report.get("summary")

    print(
        f"Benchmark status      : {report['status']}"
    )

    print(
        f"Workers               : "
        f"{report['environment']['worker_count']}"
    )

    print(
        f"Concurrency           : "
        f"{configuration['concurrency']}"
    )

    print(
        f"Warm-up jobs          : "
        f"{configuration['warmup_jobs']}"
    )

    print(
        f"Sleep duration        : "
        f"{configuration['sleep_seconds']} seconds"
    )

    if summary is not None:

        print(
            f"Measured jobs         : "
            f"{summary['total_jobs']}"
        )

        print(
            f"Accepted jobs         : "
            f"{summary['accepted_jobs']}"
        )

        print(
            f"Successful jobs       : "
            f"{summary['successful_jobs']}"
        )

        print(
            f"Failed jobs           : "
            f"{summary['failed_jobs']}"
        )

        print(
            f"Success rate          : "
            f"{summary['success_rate_percent']:.2f}%"
        )

        print(
            f"Elapsed time          : "
            f"{summary['elapsed_seconds']:.3f} seconds"
        )

        print(
            f"Submission rate       : "
            f"{summary['submission_rate_jobs_per_sec']:.3f} "
            f"jobs/sec"
        )

        print(
            f"Completion throughput : "
            f"{summary['completion_throughput_jobs_per_sec']:.3f} "
            f"jobs/sec"
        )

        print(
            f"Status poll requests  : "
            f"{summary['total_poll_requests']}"
        )

        print_latency_summary(
            "SUBMISSION LATENCY",
            summary["submission_latency"],
        )

        print_latency_summary(
            "END-TO-END LATENCY",
            summary["end_to_end_latency"],
        )

        print_latency_summary(
            "SERVER QUEUE WAIT LATENCY",
            summary["server_queue_wait_latency"],
        )

        print_latency_summary(
            "SERVER EXECUTION LATENCY",
            summary["server_execution_latency"],
        )

    else:

        print(
            f"Error: {report.get('error')}"
        )

    print(
        f"\nReports directory: {report_directory}"
    )


# ==========================================================
# COMMAND-LINE CONFIGURATION
# ==========================================================

def parse_arguments() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Run an isolated Distributed Task Queue benchmark"
        )
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=1,
    )

    parser.add_argument(
        "--jobs",
        type=int,
        default=200,
    )

    parser.add_argument(
        "--warmup",
        type=int,
        default=20,
    )

    parser.add_argument(
        "--concurrency",
        type=int,
        default=16,
    )

    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=0.1,
    )

    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.1,
    )

    parser.add_argument(
        "--job-timeout",
        type=float,
        default=120.0,
    )

    parser.add_argument(
        "--reuse-image",
        action="store_true",
        help="Use the existing application Docker image.",
    )

    args = parser.parse_args()

    for parameter in (
        "workers",
        "jobs",
        "concurrency",
    ):

        if getattr(args, parameter) < 1:

            parser.error(
                f"{parameter} must be positive."
            )

    if args.warmup < 0:

        parser.error(
            "warmup cannot be negative."
        )

    for parameter in (
        "sleep_seconds",
        "poll_interval",
        "job_timeout",
    ):

        value = getattr(
            args,
            parameter,
        )

        if (
            not math.isfinite(value)
            or value <= 0
        ):

            parser.error(
                f"{parameter} must be finite and positive."
            )

    return args


# ==========================================================
# SCRIPT ENTRY POINT
# ==========================================================

def main() -> int:

    args = parse_arguments()

    print_section(
        "DISTRIBUTED TASK QUEUE - BENCHMARK RUNNER"
    )

    print(
        f"Benchmark project: {TEST_PROJECT}"
    )

    cleanup_allowed = False

    success = False

    cleanup_success = False

    try:

        configuration = validate_test_isolation()

        cleanup_allowed = True

        start_deployment(
            workers=args.workers,
            reuse_image=args.reuse_image,
        )

        environment = collect_environment_metadata(
            configuration,
            args.workers,
        )

        print_section(
            "EXECUTE BENCHMARK WORKLOAD"
        )

        report, return_code = (
            execute_benchmark_client(args)
        )

        report["environment"] = environment

        report_directory = save_reports(
            report,
            args.workers,
        )

        print_benchmark_summary(
            report,
            report_directory,
        )

        success = (
            return_code == 0
            and report["status"] == "PASSED"
        )

    except Exception as error:

        print_section("BENCHMARK FAILED")

        print(
            f"{type(error).__name__}: {error}"
        )

    finally:

        if cleanup_allowed:

            print_section(
                "CLEANUP BENCHMARK ENVIRONMENT"
            )

            cleanup = compose(
                "down",
                "--volumes",
                "--remove-orphans",
                check=False,
            )

            cleanup_success = (
                cleanup.returncode == 0
            )

    if success and cleanup_success:

        print_section(
            "BENCHMARK COMPLETED SUCCESSFULLY"
        )

        return 0

    print_section(
        "BENCHMARK FAILED"
    )

    return 1


if __name__ == "__main__":

    raise SystemExit(main())