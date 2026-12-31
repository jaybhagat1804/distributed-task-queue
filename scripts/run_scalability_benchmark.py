from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import subprocess
import sys
import time

from datetime import datetime, timezone

from pathlib import Path

# ==========================================================
# PROJECT CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(
    __file__
).resolve().parents[1]

BENCHMARK_SCRIPT = (
    PROJECT_ROOT / "scripts" / "run_benchmark.py"
)

BENCHMARK_ROOT = (
    PROJECT_ROOT / "artifacts" / "benchmarks"
)

SCALABILITY_ROOT = (
    BENCHMARK_ROOT / "scalability"
)

ENVIRONMENT_FIELDS = (
    "git_commit",
    "git_working_tree_dirty",
    "api_image_id",
    "redis_version",
    "container_python_version",
    "docker_cpu_count",
    "docker_memory_bytes",
    "host_platform",
)

# ==========================================================
# GENERAL UTILITIES
# ==========================================================

def print_section(title: str) -> None:

    print("\n" + "=" * 70)

    print(title)

    print("=" * 70, flush=True)

def write_json(
    path: Path,
    data: dict,
) -> None:

    path.write_text(
        json.dumps(
            data,
            indent=4,
        ),
        encoding="utf-8",
    )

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

def median_metric(
    values: list[float | None],
) -> float | None:

    available_values = [
        value

        for value in values

        if value is not None
    ]

    if not available_values:

        return None

    return statistics.median(
        available_values
    )

def relative_path(
    path: Path,
) -> str:

    return str(
        path.relative_to(PROJECT_ROOT)
    )

# ==========================================================
# COMMAND-LINE CONFIGURATION
# ==========================================================

def parse_arguments() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Distributed Task Queue worker scalability benchmark"
        )
    )

    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=[1, 2, 4, 8],
    )

    parser.add_argument(
        "--repetitions",
        type=int,
        default=3,
    )

    parser.add_argument(
        "--jobs",
        type=int,
        default=1000,
    )

    parser.add_argument(
        "--warmup",
        type=int,
        default=32,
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
        "--cooldown",
        type=float,
        default=3.0,
    )

    parser.add_argument(
        "--reuse-image",
        action="store_true",
        help=(
            "Reuse an existing image instead of "
            "building the image during the first run."
        ),
    )

    args = parser.parse_args()

    if any(
        worker < 1
        for worker in args.workers
    ):

        parser.error(
            "All worker counts must be positive."
        )

    args.workers = sorted(
        set(args.workers)
    )

    if 1 not in args.workers:

        parser.error(
            "Worker counts must include 1 "
            "for baseline comparison."
        )

    for parameter in (
        "repetitions",
        "jobs",
        "concurrency",
    ):

        if getattr(args, parameter) < 1:

            parser.error(
                f"{parameter} must be positive."
            )

    if args.warmup < 0:

        parser.error(
            "Warm-up jobs cannot be negative."
        )

    for parameter in (
        "sleep_seconds",
        "poll_interval",
        "job_timeout",
    ):

        value = getattr(args, parameter)

        if (
            not math.isfinite(value)
            or value <= 0
        ):

            parser.error(
                f"{parameter} must be finite and positive."
            )

    if (
        not math.isfinite(args.cooldown)
        or args.cooldown < 0
    ):

        parser.error(
            "cooldown must be finite and non-negative."
        )

    return args

# ==========================================================
# EXPERIMENT CONFIGURATION
# ==========================================================

def create_experiment_configuration(
    args: argparse.Namespace,
) -> dict:

    return {
        "worker_counts": args.workers,

        "repetitions": args.repetitions,

        "jobs_per_run": args.jobs,

        "warmup_jobs_per_run": args.warmup,

        "concurrency": args.concurrency,

        "sleep_seconds": args.sleep_seconds,

        "poll_interval": args.poll_interval,

        "job_timeout": args.job_timeout,

        "cooldown_seconds": args.cooldown,

        "planned_runs": (
            len(args.workers) * args.repetitions
        ),

        "planned_measured_jobs": (
            len(args.workers)
            * args.repetitions
            * args.jobs
        ),

        "planned_warmup_jobs": (
            len(args.workers)
            * args.repetitions
            * args.warmup
        ),
    }

# ==========================================================
# EXPERIMENT SCHEDULING
# ==========================================================

def create_execution_schedule(
    workers: list[int],
    repetitions: int,
) -> list[tuple[int, int]]:

    schedule = []

    for repetition in range(
        1,
        repetitions + 1,
    ):

        if repetition % 2 == 1:

            execution_order = workers

        else:

            execution_order = list(
                reversed(workers)
            )

        for worker_count in execution_order:

            schedule.append(
                (
                    repetition,
                    worker_count,
                )
            )

    return schedule

# ==========================================================
# REPORT DISCOVERY
# ==========================================================

def discover_benchmark_reports() -> set[Path]:

    return set(
        BENCHMARK_ROOT.glob(
            "*/report.json"
        )
    )

# ==========================================================
# EXECUTE A SINGLE BENCHMARK
# ==========================================================

def execute_benchmark(
    *,
    args: argparse.Namespace,
    workers: int,
    reuse_image: bool,
) -> tuple[dict, Path]:

    existing_reports = (
        discover_benchmark_reports()
    )

    command = [
        sys.executable,

        str(BENCHMARK_SCRIPT),

        "--workers",
        str(workers),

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

    if reuse_image:

        command.append(
            "--reuse-image"
        )

    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        check=False,
    )

    new_reports = (
        discover_benchmark_reports()
        - existing_reports
    )

    if len(new_reports) != 1:

        raise RuntimeError(
            "Expected exactly one new benchmark report. "
            f"Found {len(new_reports)}."
        )

    report_path = next(
        iter(new_reports)
    )

    report = json.loads(
        report_path.read_text(
            encoding="utf-8"
        )
    )

    if result.returncode != 0:

        raise RuntimeError(
            "Benchmark process failed. "
            f"Report: {relative_path(report_path)}"
        )

    if report.get("status") != "PASSED":

        raise RuntimeError(
            "Benchmark report indicates failure. "
            f"Report: {relative_path(report_path)}"
        )

    return report, report_path

# ==========================================================
# VALIDATE BENCHMARK CONSISTENCY
# ==========================================================

def validate_benchmark_report(
    report: dict,
    args: argparse.Namespace,
    workers: int,
    reference_environment: dict | None,
) -> None:

    actual_configuration = (
        report["configuration"]
    )

    expected_configuration = {
        "workload": "closed-loop",

        "task_type": "sleep",

        "jobs": args.jobs,

        "warmup_jobs": args.warmup,

        "concurrency": args.concurrency,

        "sleep_seconds": args.sleep_seconds,

        "poll_interval": args.poll_interval,

        "job_timeout": args.job_timeout,
    }

    for key, expected in (
        expected_configuration.items()
    ):

        actual = actual_configuration.get(
            key
        )

        if actual != expected:

            raise RuntimeError(
                f"Inconsistent benchmark configuration "
                f"for {key}: "
                f"expected {expected}, received {actual}."
            )

    environment = report["environment"]

    if environment["worker_count"] != workers:

        raise RuntimeError(
            "Incorrect worker count in benchmark report."
        )

    summary = report["summary"]

    if (
        summary["total_jobs"] != args.jobs
        or summary["accepted_jobs"] != args.jobs
        or summary["successful_jobs"] != args.jobs
        or summary["failed_jobs"] != 0
    ):

        raise RuntimeError(
            "Benchmark workload did not complete "
            "successfully."
        )

    if len(
        report["samples"]
    ) != args.jobs:

        raise RuntimeError(
            "Incorrect number of raw job samples."
        )

    if reference_environment is not None:

        for field in ENVIRONMENT_FIELDS:

            expected = reference_environment.get(
                field
            )

            actual = environment.get(
                field
            )

            if actual != expected:

                raise RuntimeError(
                    f"Benchmark environment changed: "
                    f"{field}."
                )

# ==========================================================
# EXTRACT INDIVIDUAL RUN METRICS
# ==========================================================

def create_run_record(
    report: dict,
    report_path: Path,
    repetition: int,
) -> dict:

    summary = report["summary"]

    return {
        "workers": (
            report["environment"]["worker_count"]
        ),

        "repetition": repetition,

        "total_jobs": summary["total_jobs"],

        "successful_jobs": (
            summary["successful_jobs"]
        ),

        "failed_jobs": summary["failed_jobs"],

        "success_rate_percent": (
            summary["success_rate_percent"]
        ),

        "elapsed_seconds": (
            summary["elapsed_seconds"]
        ),

        "throughput_jobs_per_sec": (
            summary[
                "completion_throughput_jobs_per_sec"
            ]
        ),

        "submission_rate_jobs_per_sec": (
            summary[
                "submission_rate_jobs_per_sec"
            ]
        ),

        "submission_mean_ms": (
            summary["submission_latency"]["mean_ms"]
        ),

        "submission_p95_ms": (
            summary["submission_latency"]["p95_ms"]
        ),

        "end_to_end_mean_ms": (
            summary["end_to_end_latency"]["mean_ms"]
        ),

        "end_to_end_p50_ms": (
            summary["end_to_end_latency"]["p50_ms"]
        ),

        "end_to_end_p95_ms": (
            summary["end_to_end_latency"]["p95_ms"]
        ),

        "end_to_end_p99_ms": (
            summary["end_to_end_latency"]["p99_ms"]
        ),

        "queue_wait_mean_ms": (
            summary[
                "server_queue_wait_latency"
            ]["mean_ms"]
        ),

        "execution_mean_ms": (
            summary[
                "server_execution_latency"
            ]["mean_ms"]
        ),

        "report_path": relative_path(
            report_path
        ),
    }

# ==========================================================
# SCALABILITY METRIC CALCULATIONS
# ==========================================================

def aggregate_results(
    runs: list[dict],
    workers: list[int],
    sleep_seconds: float,
) -> list[dict]:

    baseline_runs = [
        run

        for run in runs

        if run["workers"] == 1
    ]

    if not baseline_runs:

        raise RuntimeError(
            "Single-worker baseline is missing."
        )

    baseline_throughput = (
        statistics.median(
            run["throughput_jobs_per_sec"]

            for run in baseline_runs
        )
    )

    baseline_p95_latency = median_metric(
        [
            run["end_to_end_p95_ms"]

            for run in baseline_runs
        ]
    )

    if baseline_throughput <= 0:

        raise RuntimeError(
            "Invalid baseline throughput."
        )

    aggregated = []

    for worker_count in workers:

        matching_runs = [
            run

            for run in runs

            if run["workers"] == worker_count
        ]

        if not matching_runs:

            raise RuntimeError(
                f"No runs found for {worker_count} workers."
            )

        throughputs = [
            run["throughput_jobs_per_sec"]

            for run in matching_runs
        ]

        median_throughput = (
            statistics.median(throughputs)
        )

        speedup = (
            median_throughput / baseline_throughput
        )

        scaling_efficiency = (
            speedup / worker_count * 100
        )

        throughput_improvement = (
            (speedup - 1) * 100
        )

        ideal_throughput = (
            worker_count / sleep_seconds
        )

        ideal_capacity_percent = (
            median_throughput
            / ideal_throughput
            * 100
        )

        median_p95 = median_metric(
            [
                run["end_to_end_p95_ms"]

                for run in matching_runs
            ]
        )

        latency_reduction = None

        if (
            baseline_p95_latency is not None
            and baseline_p95_latency > 0
            and median_p95 is not None
        ):

            latency_reduction = (
                (
                    baseline_p95_latency
                    - median_p95
                )
                / baseline_p95_latency
                * 100
            )

        throughput_stddev = (

            statistics.stdev(throughputs)

            if len(throughputs) > 1

            else None
        )

        total_jobs = sum(
            run["total_jobs"]

            for run in matching_runs
        )

        successful_jobs = sum(
            run["successful_jobs"]

            for run in matching_runs
        )

        row = {
            "workers": worker_count,

            "runs": len(matching_runs),

            "total_jobs": total_jobs,

            "successful_jobs": successful_jobs,

            "success_rate_percent": (
                successful_jobs / total_jobs * 100
            ),

            "median_throughput_jobs_per_sec": (
                median_throughput
            ),

            "mean_throughput_jobs_per_sec": (
                statistics.mean(throughputs)
            ),

            "min_throughput_jobs_per_sec": (
                min(throughputs)
            ),

            "max_throughput_jobs_per_sec": (
                max(throughputs)
            ),

            "throughput_stddev": throughput_stddev,

            "speedup": speedup,

            "scaling_efficiency_percent": (
                scaling_efficiency
            ),

            "throughput_improvement_percent": (
                throughput_improvement
            ),

            "ideal_sleep_capacity_jobs_per_sec": (
                ideal_throughput
            ),

            "ideal_capacity_percent": (
                ideal_capacity_percent
            ),

            "median_elapsed_seconds": median_metric(
                [
                    run["elapsed_seconds"]

                    for run in matching_runs
                ]
            ),

            "median_submission_mean_ms": median_metric(
                [
                    run["submission_mean_ms"]

                    for run in matching_runs
                ]
            ),

            "median_end_to_end_mean_ms": median_metric(
                [
                    run["end_to_end_mean_ms"]

                    for run in matching_runs
                ]
            ),

            "median_end_to_end_p50_ms": median_metric(
                [
                    run["end_to_end_p50_ms"]

                    for run in matching_runs
                ]
            ),

            "median_end_to_end_p95_ms": median_p95,

            "median_end_to_end_p99_ms": median_metric(
                [
                    run["end_to_end_p99_ms"]

                    for run in matching_runs
                ]
            ),

            "p95_latency_reduction_percent": (
                latency_reduction
            ),

            "median_queue_wait_mean_ms": median_metric(
                [
                    run["queue_wait_mean_ms"]

                    for run in matching_runs
                ]
            ),

            "median_execution_mean_ms": median_metric(
                [
                    run["execution_mean_ms"]

                    for run in matching_runs
                ]
            ),
        }

        aggregated.append(
            {
                key: (
                    round(value, 3)

                    if isinstance(value, float)

                    else value
                )

                for key, value in row.items()
            }
        )

    return aggregated

# ==========================================================
# DISPLAY FINAL RESULTS
# ==========================================================

def print_scalability_summary(
    aggregated: list[dict],
) -> None:

    print_section(
        "DISTRIBUTED TASK QUEUE - SCALABILITY SUMMARY"
    )

    header = (
        f"{'Workers':<10}"
        f"{'Throughput':>14}"
        f"{'Speedup':>12}"
        f"{'Efficiency':>14}"
        f"{'P95 (ms)':>14}"
        f"{'Success':>12}"
    )

    print(header)

    print("-" * len(header))

    for row in aggregated:

        print(
            f"{row['workers']:<10}"
            f"{row['median_throughput_jobs_per_sec']:>14.3f}"
            f"{row['speedup']:>11.3f}x"
            f"{row['scaling_efficiency_percent']:>13.2f}%"
            f"{row['median_end_to_end_p95_ms']:>14.3f}"
            f"{row['success_rate_percent']:>11.2f}%"
        )

# ==========================================================
# EXPERIMENT ENTRY POINT
# ==========================================================

def main() -> int:

    args = parse_arguments()

    timestamp = datetime.now(
        timezone.utc
    ).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    experiment_directory = (
        SCALABILITY_ROOT / timestamp
    )

    experiment_directory.mkdir(
        parents=True,
        exist_ok=False,
    )

    configuration = (
        create_experiment_configuration(args)
    )

    schedule = create_execution_schedule(
        args.workers,
        args.repetitions,
    )

    experiment = {
        "status": "RUNNING",
        "configuration": configuration,
        "environment": None,
        "runs": [],
    }

    checkpoint_path = (
        experiment_directory / "experiment.json"
    )

    write_json(
        checkpoint_path,
        experiment,
    )

    print_section(
        "DISTRIBUTED TASK QUEUE - SCALABILITY BENCHMARK"
    )

    print(
        json.dumps(
            configuration,
            indent=4,
        )
    )

    try:

        for run_number, (
            repetition,
            workers,
        ) in enumerate(
            schedule,
            start=1,
        ):

            print_section(
                f"RUN {run_number}/{len(schedule)} | "
                f"REPETITION {repetition} | "
                f"WORKERS {workers}"
            )

            reuse_image = (
                args.reuse_image
                or run_number > 1
            )

            report, report_path = (
                execute_benchmark(
                    args=args,
                    workers=workers,
                    reuse_image=reuse_image,
                )
            )

            validate_benchmark_report(
                report=report,
                args=args,
                workers=workers,
                reference_environment=(
                    experiment["environment"]
                ),
            )

            if experiment["environment"] is None:

                experiment["environment"] = (
                    report["environment"]
                )

                if report["environment"][
                    "git_working_tree_dirty"
                ]:

                    print(
                        "[WARNING] Git working tree is dirty. "
                        "Record this limitation when "
                        "reporting the results."
                    )

            run_record = create_run_record(
                report,
                report_path,
                repetition,
            )

            experiment["runs"].append(
                run_record
            )

            write_json(
                checkpoint_path,
                experiment,
            )

            write_csv(
                experiment_directory / "runs.csv",
                experiment["runs"],
            )

            print(
                f"\n[PASS] Run {run_number} completed"
            )

            print(
                "Throughput: "
                f"{run_record['throughput_jobs_per_sec']:.3f} "
                "jobs/sec"
            )

            if run_number < len(schedule):

                time.sleep(
                    args.cooldown
                )

        aggregated = aggregate_results(
            experiment["runs"],
            args.workers,
            args.sleep_seconds,
        )

        experiment["status"] = "PASSED"

        experiment["aggregated_results"] = (
            aggregated
        )

        experiment["completed_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        write_json(
            checkpoint_path,
            experiment,
        )

        write_json(
            experiment_directory / "summary.json",
            {
                "status": "PASSED",

                "configuration": configuration,

                "environment": experiment["environment"],

                "aggregation_method": (
                    "Median of repeated-run summaries"
                ),

                "results": aggregated,
            },
        )

        write_csv(
            experiment_directory / "scaling.csv",
            aggregated,
        )

        print_scalability_summary(
            aggregated
        )

        print(
            f"\nReports directory: "
            f"{experiment_directory}"
        )

        print_section(
            "SCALABILITY BENCHMARK COMPLETED SUCCESSFULLY"
        )

        return 0

    except (Exception, KeyboardInterrupt) as error:

        experiment["status"] = "FAILED"

        experiment["error"] = (
            f"{type(error).__name__}: {error}"
        )

        write_json(
            checkpoint_path,
            experiment,
        )

        print_section(
            "SCALABILITY BENCHMARK FAILED"
        )

        print(
            experiment["error"]
        )

        print(
            f"Partial reports: {experiment_directory}"
        )

        return 1

if __name__ == "__main__":

    raise SystemExit(main())