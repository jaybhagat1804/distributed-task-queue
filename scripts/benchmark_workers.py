import argparse
import math
import re
import time

from collections import Counter
from datetime import datetime
from pathlib import Path

import httpx


# --------------------------------------------------
# Worker Execution Log Pattern
# --------------------------------------------------

EXECUTION_PATTERN = re.compile(
    r"Worker ([0-9a-f-]{36}) executing job ([0-9a-f-]{36})"
)


# --------------------------------------------------
# Command-line Arguments
# --------------------------------------------------

def parse_arguments():

    parser = argparse.ArgumentParser(
        description="Benchmark distributed task queue workers."
    )

    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:8001",
        help="FastAPI server URL.",
    )

    parser.add_argument(
        "--jobs",
        type=int,
        default=6,
        help="Number of jobs to submit.",
    )

    parser.add_argument(
        "--seconds",
        type=float,
        default=5.0,
        help="Duration of each sleep task.",
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Expected number of participating workers.",
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Maximum batch completion time.",
    )

    parser.add_argument(
        "--logs",
        nargs="+",
        type=Path,
        required=True,
        help="Worker log files used to verify execution.",
    )

    parser.add_argument(
        "--baseline-seconds",
        type=float,
        default=None,
        help="Single-worker execution time for speedup calculation.",
    )

    args = parser.parse_args()

    if not 1 <= args.jobs <= 100:

        parser.error("--jobs must be between 1 and 100.")

    if not 1 <= args.workers <= args.jobs:

        parser.error(
            "--workers must be between 1 and the number of jobs."
        )

    if not math.isfinite(args.seconds) or not 0 < args.seconds <= 60:

        parser.error("--seconds must be greater than 0 and at most 60.")

    if not math.isfinite(args.timeout) or args.timeout <= 0:

        parser.error("--timeout must be a positive finite number.")

    if args.baseline_seconds is not None:

        if (
            not math.isfinite(args.baseline_seconds)
            or args.baseline_seconds <= 0
        ):

            parser.error(
                "--baseline-seconds must be a positive finite number."
            )

    return args


# --------------------------------------------------
# Submit Jobs
# --------------------------------------------------

def submit_jobs(
    client: httpx.Client,
    number_of_jobs: int,
    seconds: float,
) -> list[str]:

    job_ids = []

    for index in range(number_of_jobs):

        response = client.post(
            "/jobs",
            json={
                "type": "sleep",
                "data": {
                    "seconds": seconds
                },
            },
        )

        response.raise_for_status()

        if response.status_code != 202:

            raise RuntimeError(
                f"Unexpected submission status: {response.status_code}"
            )

        job = response.json()

        job_id = job["id"]

        if job_id in job_ids:

            raise RuntimeError(
                f"Duplicate job ID returned: {job_id}"
            )

        job_ids.append(job_id)

        print(
            f"Submitted job {index + 1}/{number_of_jobs}: "
            f"{job_id}"
        )

    return job_ids


# --------------------------------------------------
# Wait for Batch Completion
# --------------------------------------------------

def wait_for_completion(
    client: httpx.Client,
    job_ids: list[str],
    deadline: float,
) -> list[dict]:

    submitted_ids = set(job_ids)

    previous_counts = None

    while time.monotonic() < deadline:

        response = client.get("/jobs")

        response.raise_for_status()

        jobs = [
            job
            for job in response.json()
            if job["id"] in submitted_ids
        ]

        counts = Counter(
            job["status"]
            for job in jobs
        )

        current_counts = (
            counts["PENDING"],
            counts["RUNNING"],
            counts["DONE"],
            counts["FAILED"],
        )

        if current_counts != previous_counts:

            print(
                f"Pending: {counts['PENDING']} | "
                f"Running: {counts['RUNNING']} | "
                f"Done: {counts['DONE']} | "
                f"Failed: {counts['FAILED']}"
            )

            previous_counts = current_counts

        if counts["FAILED"] > 0:

            raise RuntimeError(
                "One or more benchmark jobs failed."
            )

        if (
            len(jobs) == len(job_ids)
            and counts["DONE"] == len(job_ids)
        ):

            return jobs

        time.sleep(0.2)

    raise TimeoutError(
        "Benchmark timed out before all jobs completed."
    )


# --------------------------------------------------
# Verify Job Results
# --------------------------------------------------

def verify_results(
    jobs: list[dict],
    seconds: float,
) -> None:

    for job in jobs:

        if job["status"] != "DONE":

            raise RuntimeError(
                f"Job {job['id']} is not completed."
            )

        if job["attempts"] != 1:

            raise RuntimeError(
                f"Job {job['id']} used {job['attempts']} attempts."
            )

        if job["result"] != {
            "slept_seconds": seconds
        }:

            raise RuntimeError(
                f"Unexpected result for job {job['id']}."
            )

    print("\nAll job results verified successfully.")


# --------------------------------------------------
# Calculate Peak Concurrent Jobs
# --------------------------------------------------

def calculate_peak_concurrency(
    jobs: list[dict],
) -> int:

    events = []

    for job in jobs:

        started_at = datetime.fromisoformat(
            job["started_at"].replace("Z", "+00:00")
        )

        completed_at = datetime.fromisoformat(
            job["completed_at"].replace("Z", "+00:00")
        )

        events.append(
            (started_at, 1)
        )

        events.append(
            (completed_at, -1)
        )

    # Completion events are processed before start
    # events when two timestamps are identical.
    events.sort(
        key=lambda event: (
            event[0],
            event[1],
        )
    )

    current_running = 0

    peak_running = 0

    for _, change in events:

        current_running += change

        peak_running = max(
            peak_running,
            current_running,
        )

    return peak_running


# --------------------------------------------------
# Verify Worker Execution Logs
# --------------------------------------------------

def verify_execution_logs(
    log_files: list[Path],
    job_ids: list[str],
) -> Counter:

    submitted_ids = set(job_ids)

    execution_counts = Counter()

    worker_counts = Counter()

    for log_file in log_files:

        content = log_file.read_text(
            encoding="utf-8"
        )

        for match in EXECUTION_PATTERN.finditer(content):

            worker_id = match.group(1)

            job_id = match.group(2)

            if job_id not in submitted_ids:

                continue

            execution_counts[job_id] += 1

            worker_counts[worker_id] += 1

    for job_id in job_ids:

        if execution_counts[job_id] != 1:

            raise RuntimeError(
                f"Job {job_id} has "
                f"{execution_counts[job_id]} recorded executions."
            )

    print(
        "Every submitted job has exactly one recorded execution."
    )

    return worker_counts


# --------------------------------------------------
# Main Benchmark
# --------------------------------------------------

def main() -> int:

    args = parse_arguments()

    print("=" * 60)
    print("DISTRIBUTED TASK QUEUE BENCHMARK")
    print("=" * 60)

    print(f"Jobs: {args.jobs}")
    print(f"Task duration: {args.seconds} seconds")
    print(f"Expected workers: {args.workers}")

    try:

        with httpx.Client(
            base_url=args.base_url,
            timeout=10.0,
        ) as client:

            # Ensure no unfinished jobs exist before benchmarking
            response = client.get("/stats")

            response.raise_for_status()

            stats = response.json()

            if stats["pending"] != 0 or stats["running"] != 0:

                raise RuntimeError(
                    "Queue must be idle before starting the benchmark."
                )

            start_time = time.monotonic()

            deadline = start_time + args.timeout

            # Submit all jobs
            job_ids = submit_jobs(
                client,
                args.jobs,
                args.seconds,
            )

            # Wait until all jobs complete
            jobs = wait_for_completion(
                client,
                job_ids,
                deadline,
            )

            elapsed_time = (
                time.monotonic() - start_time
            )

            # Verify execution results
            verify_results(
                jobs,
                args.seconds,
            )

            # Calculate concurrency
            peak_concurrency = (
                calculate_peak_concurrency(jobs)
            )

            # Verify worker participation and execution counts
            worker_counts = verify_execution_logs(
                args.logs,
                job_ids,
            )

            observed_workers = len(worker_counts)

            if observed_workers != args.workers:

                raise RuntimeError(
                    f"Expected {args.workers} participating workers, "
                    f"observed {observed_workers}."
                )

            if peak_concurrency != args.workers:

                raise RuntimeError(
                    f"Expected peak concurrency {args.workers}, "
                    f"observed {peak_concurrency}."
                )

            throughput = (
                args.jobs / elapsed_time
            )

            total_task_time = (
                args.jobs * args.seconds
            )

            print("\n" + "=" * 60)
            print("BENCHMARK RESULTS")
            print("=" * 60)

            print(f"Jobs submitted: {args.jobs}")
            print(f"Jobs completed: {len(jobs)}")
            print("Jobs failed: 0")
            print(f"Participating workers: {observed_workers}")
            print(f"Peak concurrent jobs: {peak_concurrency}")
            print(f"Elapsed time: {elapsed_time:.3f} seconds")
            print(f"Throughput: {throughput:.3f} jobs/sec")

            print(
                f"Total requested task duration: "
                f"{total_task_time:.3f} seconds"
            )

            print(
                f"Task-time-to-wall-time ratio: "
                f"{total_task_time / elapsed_time:.3f}x"
            )

            if args.baseline_seconds is not None:

                speedup = (
                    args.baseline_seconds / elapsed_time
                )

                efficiency = (
                    speedup / args.workers
                ) * 100

                print(
                    f"Speedup over single worker: {speedup:.3f}x"
                )

                print(
                    f"Parallel efficiency: {efficiency:.2f}%"
                )

            print("\nWorker distribution:")

            for worker_id, count in sorted(
                worker_counts.items()
            ):

                print(
                    f"Worker {worker_id}: {count} job(s)"
                )

            print("\nBenchmark completed successfully.")

    except (
        httpx.HTTPError,
        RuntimeError,
        ValueError,
        OSError,
    ) as exc:

        print(f"\nBenchmark failed: {exc}")

        return 1

    return 0


if __name__ == "__main__":

    raise SystemExit(main())