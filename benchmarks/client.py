from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time

from concurrent.futures import (
    ThreadPoolExecutor,
    as_completed,
)

from datetime import datetime, timezone

from urllib.request import (
    Request,
    urlopen,
)


# ==========================================================
# BENCHMARK CONSTANTS
# ==========================================================

HTTP_TIMEOUT = 10.0

TERMINAL_STATUSES = {
    "DONE",
    "FAILED",
}


# ==========================================================
# HTTP CLIENT
# ==========================================================

def request_json(
    base_url: str,
    method: str,
    path: str,
    *,
    expected_status: int,
    body: dict | None = None,
) -> dict:

    headers = {}

    encoded_body = None

    if body is not None:

        encoded_body = json.dumps(
            body
        ).encode("utf-8")

        headers["Content-Type"] = (
            "application/json"
        )

    request = Request(
        url=base_url.rstrip("/") + path,
        data=encoded_body,
        headers=headers,
        method=method,
    )

    with urlopen(
        request,
        timeout=HTTP_TIMEOUT,
    ) as response:

        if response.status != expected_status:

            raise RuntimeError(
                f"{method} {path}: "
                f"expected HTTP {expected_status}, "
                f"received HTTP {response.status}."
            )

        response_body = response.read()

    return json.loads(response_body)


# ==========================================================
# PERCENTILE AND LATENCY CALCULATIONS
# ==========================================================

def percentile(
    values: list[float],
    percentage: float,
) -> float | None:

    if not values:
        return None

    if not 0 < percentage <= 100:

        raise ValueError(
            "Percentile must be between 0 and 100."
        )

    sorted_values = sorted(values)

    rank = math.ceil(
        percentage / 100 * len(sorted_values)
    )

    return sorted_values[rank - 1]


def summarize_latency(
    values: list[float],
) -> dict:

    if not values:

        return {
            "count": 0,
            "min_ms": None,
            "max_ms": None,
            "mean_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
        }

    return {
        "count": len(values),

        "min_ms": round(
            min(values),
            3,
        ),

        "max_ms": round(
            max(values),
            3,
        ),

        "mean_ms": round(
            statistics.mean(values),
            3,
        ),

        "p50_ms": round(
            percentile(values, 50),
            3,
        ),

        "p95_ms": round(
            percentile(values, 95),
            3,
        ),

        "p99_ms": round(
            percentile(values, 99),
            3,
        ),
    }


# ==========================================================
# SERVER-SIDE TIMESTAMP UTILITIES
# ==========================================================

def timestamp_difference_ms(
    start_value: str | None,
    end_value: str | None,
) -> float | None:

    if not start_value or not end_value:

        return None

    try:

        start = datetime.fromisoformat(
            start_value
        )

        end = datetime.fromisoformat(
            end_value
        )

        duration = (
            end - start
        ).total_seconds() * 1000

        if duration < 0:
            return None

        return duration

    except (TypeError, ValueError):

        return None


def extract_server_timings(
    job: dict,
) -> tuple[float | None, float | None]:

    created_at = job.get("created_at")

    started_at = job.get("started_at")

    completed_at = (
        job.get("completed_at")
        or job.get("finished_at")
    )

    queue_wait_ms = timestamp_difference_ms(
        created_at,
        started_at,
    )

    execution_ms = timestamp_difference_ms(
        started_at,
        completed_at,
    )

    return queue_wait_ms, execution_ms


# ==========================================================
# SINGLE JOB BENCHMARK
# ==========================================================

def benchmark_job(
    index: int,
    *,
    base_url: str,
    sleep_seconds: float,
    poll_interval: float,
    job_timeout: float,
    batch_started_at: float,
) -> dict:

    started_at = time.perf_counter()

    deadline = started_at + job_timeout

    record = {
        "index": index,
        "job_id": None,
        "accepted": False,
        "success": False,
        "status": "UNKNOWN",
        "attempts": None,
        "submission_latency_ms": None,
        "end_to_end_latency_ms": None,
        "server_queue_wait_ms": None,
        "server_execution_ms": None,
        "submission_offset_ms": (
            started_at - batch_started_at
        ) * 1000,
        "completion_offset_ms": None,
        "poll_requests": 0,
        "error": None,
    }

    try:

        # --------------------------------------------------
        # SUBMIT THE JOB
        # --------------------------------------------------

        job = request_json(
            base_url,
            "POST",
            "/jobs",
            expected_status=202,
            body={
                "type": "sleep",
                "data": {
                    "seconds": sleep_seconds,
                },
            },
        )

        submission_finished_at = (
            time.perf_counter()
        )

        record["accepted"] = True

        record["submission_latency_ms"] = (
            submission_finished_at - started_at
        ) * 1000

        job_id = (
            job.get("id")
            or job.get("job_id")
        )

        if not job_id:

            raise RuntimeError(
                "Job response did not contain a job ID."
            )

        record["job_id"] = str(job_id)

        # --------------------------------------------------
        # POLL UNTIL TERMINAL STATE
        # --------------------------------------------------

        while time.perf_counter() < deadline:

            job = request_json(
                base_url,
                "GET",
                f"/jobs/{job_id}",
                expected_status=200,
            )

            record["poll_requests"] += 1

            status = job["status"]

            record["status"] = status

            if status in TERMINAL_STATUSES:

                completed_at = time.perf_counter()

                record["end_to_end_latency_ms"] = (
                    completed_at - started_at
                ) * 1000

                record["attempts"] = job.get(
                    "attempts"
                )

                (
                    queue_wait_ms,
                    execution_ms,
                ) = extract_server_timings(job)

                record["server_queue_wait_ms"] = (
                    queue_wait_ms
                )

                record["server_execution_ms"] = (
                    execution_ms
                )

                if status != "DONE":

                    raise RuntimeError(
                        f"Job finished with status {status}."
                    )

                if job.get("attempts") != 1:

                    raise RuntimeError(
                        "Benchmark job required "
                        "multiple execution attempts."
                    )

                expected_result = {
                    "slept_seconds": float(
                        sleep_seconds
                    )
                }

                if job.get("result") != expected_result:

                    raise RuntimeError(
                        "Benchmark job returned "
                        "an unexpected result."
                    )

                record["success"] = True

                return record

            time.sleep(
                poll_interval
            )

        raise TimeoutError(
            f"Job did not complete within "
            f"{job_timeout} seconds."
        )

    except Exception as error:

        record["error"] = (
            f"{type(error).__name__}: {error}"
        )

        return record

    finally:

        record["completion_offset_ms"] = (
            time.perf_counter() - batch_started_at
        ) * 1000


# ==========================================================
# CONCURRENT BENCHMARK EXECUTION
# ==========================================================

def run_batch(
    *,
    total_jobs: int,
    concurrency: int,
    base_url: str,
    sleep_seconds: float,
    poll_interval: float,
    job_timeout: float,
    label: str,
) -> tuple[list[dict], float]:

    if total_jobs == 0:

        return [], 0.0

    results = []

    started_at = time.perf_counter()

    with ThreadPoolExecutor(
        max_workers=min(
            concurrency,
            total_jobs,
        )
    ) as executor:

        futures = [
            executor.submit(
                benchmark_job,
                index,
                base_url=base_url,
                sleep_seconds=sleep_seconds,
                poll_interval=poll_interval,
                job_timeout=job_timeout,
                batch_started_at=started_at,
            )

            for index in range(
                1,
                total_jobs + 1,
            )
        ]

        completed_count = 0

        progress_interval = max(
            1,
            total_jobs // 10,
        )

        for future in as_completed(futures):

            result = future.result()

            results.append(result)

            completed_count += 1

            if (
                completed_count % progress_interval == 0
                or completed_count == total_jobs
            ):

                print(
                    f"[{label}] "
                    f"{completed_count}/{total_jobs} jobs processed",
                    file=sys.stderr,
                    flush=True,
                )

    elapsed_seconds = (
        time.perf_counter() - started_at
    )

    results.sort(
        key=lambda record: record["index"]
    )

    return results, elapsed_seconds


# ==========================================================
# BENCHMARK METRIC GENERATION
# ==========================================================

def generate_summary(
    records: list[dict],
    elapsed_seconds: float,
) -> dict:

    accepted_records = [
        record

        for record in records

        if record["accepted"]
    ]

    successful_records = [
        record

        for record in records

        if record["success"]
    ]

    total_jobs = len(records)

    accepted_jobs = len(
        accepted_records
    )

    successful_jobs = len(
        successful_records
    )

    failed_jobs = (
        total_jobs - successful_jobs
    )

    submission_latencies = [
        record["submission_latency_ms"]

        for record in accepted_records

        if record["submission_latency_ms"]
        is not None
    ]

    end_to_end_latencies = [
        record["end_to_end_latency_ms"]

        for record in successful_records

        if record["end_to_end_latency_ms"]
        is not None
    ]

    server_queue_waits = [
        record["server_queue_wait_ms"]

        for record in successful_records

        if record["server_queue_wait_ms"]
        is not None
    ]

    server_execution_times = [
        record["server_execution_ms"]

        for record in successful_records

        if record["server_execution_ms"]
        is not None
    ]

    submission_rate = (
        accepted_jobs / elapsed_seconds

        if elapsed_seconds > 0

        else 0.0
    )

    completion_throughput = (
        successful_jobs / elapsed_seconds

        if elapsed_seconds > 0

        else 0.0
    )

    success_rate = (
        successful_jobs / total_jobs * 100

        if total_jobs > 0

        else 0.0
    )

    total_poll_requests = sum(
        record["poll_requests"]

        for record in records
    )

    return {
        "total_jobs": total_jobs,

        "accepted_jobs": accepted_jobs,

        "successful_jobs": successful_jobs,

        "failed_jobs": failed_jobs,

        "success_rate_percent": round(
            success_rate,
            2,
        ),

        "elapsed_seconds": round(
            elapsed_seconds,
            3,
        ),

        "submission_rate_jobs_per_sec": round(
            submission_rate,
            3,
        ),

        "completion_throughput_jobs_per_sec": round(
            completion_throughput,
            3,
        ),

        "total_poll_requests": total_poll_requests,

        "submission_latency": summarize_latency(
            submission_latencies
        ),

        "end_to_end_latency": summarize_latency(
            end_to_end_latencies
        ),

        "server_queue_wait_latency": summarize_latency(
            server_queue_waits
        ),

        "server_execution_latency": summarize_latency(
            server_execution_times
        ),
    }


# ==========================================================
# COMMAND-LINE CONFIGURATION
# ==========================================================

def parse_arguments() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Distributed Task Queue benchmark client"
        )
    )

    parser.add_argument(
        "--base-url",
        default="http://api:8000",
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

    args = parser.parse_args()

    if args.jobs < 1:
        parser.error("--jobs must be positive")

    if args.warmup < 0:
        parser.error("--warmup cannot be negative")

    if args.concurrency < 1:
        parser.error("--concurrency must be positive")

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
                f"{parameter} must be finite and positive"
            )

    return args


# ==========================================================
# BENCHMARK ENTRY POINT
# ==========================================================

def main() -> int:

    args = parse_arguments()

    request_json(
        args.base_url,
        "GET",
        "/ready",
        expected_status=200,
    )

    configuration = {
        "workload": "closed-loop",
        "task_type": "sleep",
        "jobs": args.jobs,
        "warmup_jobs": args.warmup,
        "concurrency": args.concurrency,
        "sleep_seconds": args.sleep_seconds,
        "poll_interval": args.poll_interval,
        "job_timeout": args.job_timeout,
    }

    print(
        "\nStarting warm-up workload...",
        file=sys.stderr,
        flush=True,
    )

    warmup_records, warmup_elapsed = run_batch(
        total_jobs=args.warmup,
        concurrency=args.concurrency,
        base_url=args.base_url,
        sleep_seconds=args.sleep_seconds,
        poll_interval=args.poll_interval,
        job_timeout=args.job_timeout,
        label="WARMUP",
    )

    warmup_summary = generate_summary(
        warmup_records,
        warmup_elapsed,
    )

    if warmup_summary["failed_jobs"] > 0:

        report = {
            "status": "FAILED",
            "error": "Warm-up workload failed.",
            "configuration": configuration,
            "warmup_summary": warmup_summary,
            "warmup_samples": warmup_records,
            "samples": [],
        }

        print(json.dumps(report))

        return 1

    print(
        "\nStarting measured workload...",
        file=sys.stderr,
        flush=True,
    )

    records, elapsed_seconds = run_batch(
        total_jobs=args.jobs,
        concurrency=args.concurrency,
        base_url=args.base_url,
        sleep_seconds=args.sleep_seconds,
        poll_interval=args.poll_interval,
        job_timeout=args.job_timeout,
        label="BENCHMARK",
    )

    summary = generate_summary(
        records,
        elapsed_seconds,
    )

    success = (
        summary["successful_jobs"] == args.jobs
    )

    report = {
        "status": (
            "PASSED" if success else "FAILED"
        ),

        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "configuration": configuration,

        "warmup_summary": warmup_summary,

        "summary": summary,

        "samples": records,
    }

    print(json.dumps(report))

    return 0 if success else 1


if __name__ == "__main__":

    raise SystemExit(main())