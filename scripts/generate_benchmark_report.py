from __future__ import annotations

import argparse
import json
import statistics

from datetime import datetime, timezone

from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt


# ==========================================================
# PROJECT CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(
    __file__
).resolve().parents[1]

BENCHMARK_ROOT = (
    PROJECT_ROOT / "artifacts" / "benchmarks"
)

DEFAULT_OUTPUT_DIRECTORY = (
    PROJECT_ROOT / "docs" / "benchmarks"
)

WORKER_COLORS = {
    1: "#64748B",
    2: "#0D9488",
    4: "#2563EB",
    8: "#7C3AED",
}

PRIMARY_COLOR = "#2563EB"

SUCCESS_COLOR = "#059669"

SECONDARY_COLOR = "#64748B"

WARNING_COLOR = "#D97706"


# ==========================================================
# MATPLOTLIB CONFIGURATION
# ==========================================================

def configure_plot_style() -> None:

    plt.rcParams.update(
        {
            "figure.facecolor": "white",

            "axes.facecolor": "white",

            "axes.edgecolor": "#CBD5E1",

            "axes.labelcolor": "#334155",

            "axes.titlecolor": "#0F172A",

            "axes.titlesize": 15,

            "axes.titleweight": "bold",

            "axes.labelsize": 11,

            "font.family": "DejaVu Sans",

            "font.size": 10,

            "xtick.color": "#475569",

            "ytick.color": "#475569",

            "grid.color": "#E2E8F0",

            "grid.alpha": 0.8,

            "axes.spines.top": False,

            "axes.spines.right": False,

            "savefig.dpi": 180,

            "legend.frameon": False,
        }
    )


# ==========================================================
# GENERAL UTILITIES
# ==========================================================

def read_json(path: Path) -> dict:

    return json.loads(
        path.read_text(
            encoding="utf-8"
        )
    )


def require(
    condition: bool,
    message: str,
) -> None:

    if not condition:

        raise ValueError(message)


def save_figure(
    figure,
    output_directory: Path,
    filename: str,
) -> None:

    figure.tight_layout()

    destination = (
        output_directory / filename
    )

    figure.savefig(
        destination,
        bbox_inches="tight",
        facecolor="white",
    )

    plt.close(figure)

    print(
        f"[PASS] Generated {filename}"
    )


def milliseconds_to_seconds(
    value: float,
) -> float:

    return value / 1000


def format_metric(
    value: float | None,
    digits: int = 3,
) -> str:

    if value is None:

        return "N/A"

    return f"{value:.{digits}f}"


# ==========================================================
# REPORT VALIDATION
# ==========================================================

def validate_scalability_report(
    report: dict,
) -> None:

    require(
        report["status"] == "PASSED",

        "Scalability benchmark did not pass.",
    )

    configuration = report[
        "configuration"
    ]

    require(
        sorted(
            configuration["worker_counts"]
        ) == [1, 2, 4, 8],

        "Expected worker configurations 1, 2, 4 and 8.",
    )

    require(
        configuration["repetitions"] >= 3,

        "Expected at least three repetitions.",
    )

    require(
        configuration["jobs_per_run"] >= 1000,

        "Expected the formal scalability experiment.",
    )

    results = report["results"]

    require(
        sorted(
            row["workers"]

            for row in results
        ) == [1, 2, 4, 8],

        "Incomplete scalability results.",
    )

    for result in results:

        require(
            result["runs"]
            == configuration["repetitions"],

            "Unexpected benchmark repetition count.",
        )

        require(
            result["total_jobs"] == (
                configuration["jobs_per_run"]
                * configuration["repetitions"]
            ),

            "Unexpected measured job count.",
        )

        require(
            result["successful_jobs"]
            == result["total_jobs"],

            "Scalability run contains failed jobs.",
        )


def validate_fault_report(
    report: dict,
) -> None:

    require(
        report["status"] == "PASSED",

        "Fault-tolerance benchmark did not pass.",
    )

    require(
        report["cleanup_success"],

        "Fault benchmark cleanup was unsuccessful.",
    )

    trials = report[
        "configuration"
    ]["trials"]

    require(
        trials >= 5,

        "Expected the formal fault benchmark.",
    )

    require(
        len(report["crash_trials"]) == trials,

        "Incomplete worker crash measurements.",
    )

    require(
        len(report["retry_trials"]) == trials,

        "Incomplete retry measurements.",
    )

    require(
        all(
            trial["success"]

            for trial in report["crash_trials"]
        ),

        "Worker recovery experiment contains failures.",
    )

    require(
        all(
            trial["success"]

            for trial in report["retry_trials"]
        ),

        "Retry experiment contains failures.",
    )


# ==========================================================
# FIND EXISTING BENCHMARK REPORTS
# ==========================================================

def select_latest_valid_report(
    root: Path,
    filename: str,
    validator,
) -> Path:

    candidates = sorted(
        root.glob(
            f"*/{filename}"
        ),
        key=lambda path: path.parent.name,
        reverse=True,
    )

    for candidate in candidates:

        try:

            report = read_json(candidate)

            validator(report)

            return candidate

        except (
            ValueError,
            KeyError,
            TypeError,
            OSError,
        ):

            continue

    raise FileNotFoundError(
        f"No valid formal report found in {root}."
    )


def find_preliminary_baseline() -> dict | None:

    candidates = sorted(
        BENCHMARK_ROOT.glob(
            "*/report.json"
        ),
        key=lambda path: path.parent.name,
        reverse=True,
    )

    for candidate in candidates:

        report = read_json(
            candidate
        )

        configuration = report.get(
            "configuration",
            {},
        )

        environment = report.get(
            "environment",
            {},
        )

        if (
            report.get("status") == "PASSED"

            and configuration.get("jobs") == 200

            and environment.get("worker_count") == 1
        ):

            return {
                "configuration": configuration,

                "environment": environment,

                "summary": report["summary"],
            }

    return None


# ==========================================================
# LOAD RAW JOB LATENCIES
# ==========================================================

def load_latency_samples(
    scalability_report_path: Path,
    scalability_report: dict,
) -> dict[int, list[float]]:

    experiment_path = (
        scalability_report_path.parent
        / "experiment.json"
    )

    experiment = read_json(
        experiment_path
    )

    require(
        experiment["status"] == "PASSED",

        "Scalability experiment was incomplete.",
    )

    require(
        experiment["configuration"]
        == scalability_report["configuration"],

        "Experiment configuration mismatch.",
    )

    samples_by_worker = {
        workers: []

        for workers in (1, 2, 4, 8)
    }

    seen_reports = set()

    for run in experiment["runs"]:

        report_path = (
            PROJECT_ROOT / run["report_path"]
        ).resolve()

        require(
            report_path.is_relative_to(
                BENCHMARK_ROOT.resolve()
            ),

            "Unexpected raw benchmark report location.",
        )

        require(
            report_path not in seen_reports,

            "Duplicate benchmark report detected.",
        )

        seen_reports.add(
            report_path
        )

        raw_report = read_json(
            report_path
        )

        require(
            raw_report["status"] == "PASSED",

            "Raw benchmark report did not pass.",
        )

        workers = run["workers"]

        require(
            raw_report["environment"]["worker_count"]
            == workers,

            "Raw report worker count mismatch.",
        )

        require(
            raw_report["environment"]["api_image_id"]
            == scalability_report[
                "environment"
            ]["api_image_id"],

            "Application image changed between runs.",
        )

        expected_jobs = scalability_report[
            "configuration"
        ]["jobs_per_run"]

        require(
            len(raw_report["samples"]) == expected_jobs,

            "Unexpected raw sample count.",
        )

        for sample in raw_report["samples"]:

            require(
                sample["success"],

                "Unexpected unsuccessful job sample.",
            )

            latency = sample[
                "end_to_end_latency_ms"
            ]

            require(
                latency is not None,

                "End-to-end latency is missing.",
            )

            samples_by_worker[workers].append(
                latency
            )

    for result in scalability_report["results"]:

        workers = result["workers"]

        expected = result["total_jobs"]

        actual = len(
            samples_by_worker[workers]
        )

        require(
            actual == expected,

            f"Expected {expected} samples for "
            f"{workers} workers, received {actual}.",
        )

    return samples_by_worker


# ==========================================================
# GRAPH 1: THROUGHPUT SCALABILITY
# ==========================================================

def plot_throughput(
    results: list[dict],
    output_directory: Path,
) -> None:

    workers = [
        row["workers"]

        for row in results
    ]

    measured = [
        row["median_throughput_jobs_per_sec"]

        for row in results
    ]

    baseline = measured[0]

    ideal = [
        baseline * worker_count

        for worker_count in workers
    ]

    lower_errors = [
        max(
            0,
            row["median_throughput_jobs_per_sec"]
            - row["min_throughput_jobs_per_sec"],
        )

        for row in results
    ]

    upper_errors = [
        max(
            0,
            row["max_throughput_jobs_per_sec"]
            - row["median_throughput_jobs_per_sec"],
        )

        for row in results
    ]

    figure, axis = plt.subplots(
        figsize=(10, 6)
    )

    axis.plot(
        workers,
        ideal,
        linestyle="--",
        color=SECONDARY_COLOR,
        marker="o",
        label="Ideal linear scaling",
    )

    axis.errorbar(
        workers,
        measured,
        yerr=[
            lower_errors,
            upper_errors,
        ],
        capsize=5,
        color=PRIMARY_COLOR,
        marker="o",
        linewidth=2.5,
        markersize=7,
        label="Measured median throughput",
    )

    for worker_count, throughput in zip(
        workers,
        measured,
    ):

        axis.annotate(
            f"{throughput:.2f}",
            (worker_count, throughput),
            xytext=(0, -17),
            textcoords="offset points",
            ha="center",
            color=PRIMARY_COLOR,
            fontweight="bold",
        )

    axis.set_ylim(
        0,
        max(ideal) * 1.12,
    )

    axis.set_xticks(workers)

    axis.set_xlabel(
        "Number of workers"
    )

    axis.set_ylabel(
        "Completed jobs per second"
    )

    axis.set_title(
        "Worker Throughput Scalability"
    )

    axis.grid(
        axis="y"
    )

    axis.legend(
        loc="upper left"
    )

    axis.text(
        0.01,
        0.97,
        "Error bars show observed min-max range",
        transform=axis.transAxes,
        va="top",
        fontsize=8,
        color=SECONDARY_COLOR,
    )

    # Keep the explanatory caption below the plot.
    axis.texts[-1].set_position(
        (0.01, -0.15)
    )

    save_figure(
        figure,
        output_directory,
        "throughput.png",
    )


# ==========================================================
# GRAPH 2: SPEEDUP AND SCALING EFFICIENCY
# ==========================================================

def plot_scaling_efficiency(
    results: list[dict],
    output_directory: Path,
) -> None:

    worker_counts = [
        row["workers"]

        for row in results
    ]

    labels = [
        str(workers)

        for workers in worker_counts
    ]

    speedups = [
        row["speedup"]

        for row in results
    ]

    efficiencies = [
        row["scaling_efficiency_percent"]

        for row in results
    ]

    figure, axes = plt.subplots(
        1,
        2,
        figsize=(13, 5.5),
    )

    axes[0].plot(
        worker_counts,
        worker_counts,
        "--",
        color=SECONDARY_COLOR,
        label="Ideal speedup",
    )

    axes[0].plot(
        worker_counts,
        speedups,
        "o-",
        color=PRIMARY_COLOR,
        linewidth=2.5,
        label="Measured speedup",
    )

    for x, value in zip(
        worker_counts,
        speedups,
    ):

        axes[0].annotate(
            f"{value:.2f}x",
            (x, value),
            xytext=(0, -17),
            textcoords="offset points",
            ha="center",
        )

    axes[0].set_title(
        "Parallel Speedup"
    )

    axes[0].set_xlabel(
        "Workers"
    )

    axes[0].set_ylabel(
        "Speedup relative to one worker"
    )

    axes[0].set_xticks(
        worker_counts
    )

    axes[0].set_ylim(
        0,
        max(worker_counts) * 1.1,
    )

    axes[0].legend()

    axes[0].grid(
        axis="y"
    )

    bars = axes[1].bar(
        labels,
        efficiencies,
        color=[
            WORKER_COLORS[workers]

            for workers in worker_counts
        ],
        width=0.55,
    )

    axes[1].axhline(
        100,
        linestyle="--",
        color=SECONDARY_COLOR,
        linewidth=1.2,
    )

    axes[1].bar_label(
        bars,
        labels=[
            f"{value:.2f}%"

            for value in efficiencies
        ],
        padding=4,
    )

    axes[1].set_ylim(
        0,
        max(115, max(efficiencies) * 1.12),
    )

    axes[1].set_title(
        "Scaling Efficiency"
    )

    axes[1].set_xlabel(
        "Workers"
    )

    axes[1].set_ylabel(
        "Efficiency (%)"
    )

    axes[1].grid(
        axis="y"
    )

    save_figure(
        figure,
        output_directory,
        "scaling_efficiency.png",
    )


# ==========================================================
# GRAPH 3: LATENCY PERCENTILES
# ==========================================================

def plot_latency_percentiles(
    results: list[dict],
    output_directory: Path,
) -> None:

    workers = [
        row["workers"]

        for row in results
    ]

    figure, axis = plt.subplots(
        figsize=(10, 6)
    )

    series = (
        (
            "median_end_to_end_p50_ms",
            "P50",
            SUCCESS_COLOR,
        ),
        (
            "median_end_to_end_p95_ms",
            "P95",
            PRIMARY_COLOR,
        ),
        (
            "median_end_to_end_p99_ms",
            "P99",
            WARNING_COLOR,
        ),
    )

    for field, label, color in series:

        values = [
            row[field]

            for row in results
        ]

        axis.plot(
            workers,
            values,
            marker="o",
            linewidth=2.3,
            markersize=6,
            color=color,
            label=label,
        )

    axis.set_title(
        "End-to-End Latency Percentiles"
    )

    axis.set_xlabel(
        "Number of workers"
    )

    axis.set_ylabel(
        "Latency (milliseconds)"
    )

    axis.set_xticks(workers)

    axis.set_ylim(bottom=0)

    axis.grid(
        axis="y"
    )

    axis.legend()

    save_figure(
        figure,
        output_directory,
        "latency_percentiles.png",
    )


# ==========================================================
# GRAPH 4: QUEUE WAITING AND EXECUTION LATENCY
# ==========================================================

def plot_queue_and_execution(
    results: list[dict],
    output_directory: Path,
) -> None:

    workers = [
        row["workers"]

        for row in results
    ]

    waiting = [
        row["median_queue_wait_mean_ms"]

        for row in results
    ]

    execution = [
        row["median_execution_mean_ms"]

        for row in results
    ]

    figure, axes = plt.subplots(
        1,
        2,
        figsize=(13, 5.5),
    )

    metric_data = (
        (
            axes[0],
            waiting,
            "Server Queue Waiting",
            PRIMARY_COLOR,
        ),
        (
            axes[1],
            execution,
            "Server Execution Duration",
            SUCCESS_COLOR,
        ),
    )

    for axis, values, title, color in metric_data:

        available = [
            (
                str(worker_count),
                value,
            )

            for worker_count, value in zip(
                workers,
                values,
            )

            if value is not None
        ]

        if available:

            labels = [
                label

                for label, _ in available
            ]

            measurements = [
                value

                for _, value in available
            ]

            bars = axis.bar(
                labels,
                measurements,
                width=0.55,
                color=color,
            )

            axis.bar_label(
                bars,
                labels=[
                    f"{value:.2f}"

                    for value in measurements
                ],
                padding=4,
            )

            axis.set_ylim(
                0,
                max(measurements) * 1.2,
            )

        else:

            axis.text(
                0.5,
                0.5,
                "Server timestamps unavailable",
                ha="center",
                transform=axis.transAxes,
            )

        axis.set_title(title)

        axis.set_xlabel("Workers")

        axis.set_ylabel(
            "Median run-level mean (ms)"
        )

        axis.grid(axis="y")

    save_figure(
        figure,
        output_directory,
        "queue_and_execution.png",
    )


# ==========================================================
# GRAPH 5: EMPIRICAL LATENCY DISTRIBUTION
# ==========================================================

def plot_latency_cdf(
    samples_by_worker: dict[int, list[float]],
    output_directory: Path,
) -> None:

    figure, axis = plt.subplots(
        figsize=(10, 6)
    )

    for workers, samples in sorted(
        samples_by_worker.items()
    ):

        ordered_latencies = sorted(
            milliseconds_to_seconds(value)

            for value in samples
        )

        sample_count = len(
            ordered_latencies
        )

        probabilities = [
            index / sample_count

            for index in range(
                1,
                sample_count + 1,
            )
        ]

        axis.step(
            [0.0] + ordered_latencies,
            [0.0] + probabilities,
            where="post",
            linewidth=2,
            color=WORKER_COLORS[workers],
            label=(
                f"{workers} workers "
                f"(n={sample_count:,})"
            ),
        )

    axis.axhline(
        0.95,
        linestyle="--",
        color=SECONDARY_COLOR,
        linewidth=1,
        label="95th percentile level",
    )

    axis.set_title(
        "Empirical End-to-End Latency Distribution"
    )

    axis.set_xlabel(
        "End-to-end latency (seconds)"
    )

    axis.set_ylabel(
        "Fraction of completed jobs"
    )

    axis.set_xlim(left=0)

    axis.set_ylim(
        0,
        1.03,
    )

    axis.grid(
        alpha=0.5
    )

    axis.legend(
        loc="lower right"
    )

    save_figure(
        figure,
        output_directory,
        "latency_cdf.png",
    )


# ==========================================================
# GRAPH 6: WORKER CRASH RECOVERY
# ==========================================================

def plot_crash_recovery(
    fault_report: dict,
    output_directory: Path,
) -> None:

    trials = fault_report[
        "crash_trials"
    ]

    positions = list(
        range(len(trials))
    )

    width = 0.24

    figure, axis = plt.subplots(
        figsize=(11, 6)
    )

    series = (
        (
            "heartbeat_expiration_ms",
            "Heartbeat expired",
            SECONDARY_COLOR,
        ),
        (
            "job_recovery_ms",
            "Job recovered to PENDING",
            PRIMARY_COLOR,
        ),
        (
            "crash_to_completion_ms",
            "Job completed",
            SUCCESS_COLOR,
        ),
    )

    for index, (
        field,
        label,
        color,
    ) in enumerate(series):

        values = [
            milliseconds_to_seconds(
                trial[field]
            )

            for trial in trials
        ]

        offsets = [
            position + (index - 1) * width

            for position in positions
        ]

        axis.bar(
            offsets,
            values,
            width=width,
            color=color,
            label=label,
        )

    axis.set_xticks(
        positions,
        [
            f"Trial {trial['trial']}"

            for trial in trials
        ],
    )

    axis.set_title(
        "Worker Crash Recovery Milestones"
    )

    axis.set_ylabel(
        "Seconds after termination acknowledgement"
    )

    axis.set_ylim(
        bottom=0
    )

    axis.grid(
        axis="y"
    )

    axis.legend(
        loc="best"
    )

    save_figure(
        figure,
        output_directory,
        "crash_recovery.png",
    )


# ==========================================================
# GRAPH 7: RETRY PERFORMANCE
# ==========================================================

def plot_retry_performance(
    fault_report: dict,
    output_directory: Path,
) -> None:

    figure, axes = plt.subplots(
        1,
        2,
        figsize=(13, 5.5),
    )

    retry_intervals = fault_report[
        "retry_intervals"
    ]

    attempts = sorted(
        {
            interval["previous_attempt"]

            for interval in retry_intervals
        }
    )

    labels = []

    median_waits = []

    counts = []

    for attempt in attempts:

        observations = [
            interval["observed_retry_wait_ms"]

            for interval in retry_intervals

            if (
                interval["previous_attempt"] == attempt

                and interval[
                    "observed_retry_wait_ms"
                ] is not None
            )
        ]

        if observations:

            labels.append(
                f"{attempt} to {attempt + 1}"
            )

            median_waits.append(
                milliseconds_to_seconds(
                    statistics.median(
                        observations
                    )
                )
            )

            counts.append(
                len(observations)
            )

    if median_waits:

        bars = axes[0].bar(
            labels,
            median_waits,
            width=0.55,
            color=PRIMARY_COLOR,
        )

        axes[0].bar_label(
            bars,
            labels=[
                f"{value:.2f}s\n(n={count})"

                for value, count in zip(
                    median_waits,
                    counts,
                )
            ],
            padding=4,
        )

        axes[0].set_ylim(
            0,
            max(median_waits) * 1.25,
        )

    else:

        axes[0].text(
            0.5,
            0.5,
            "Retry intervals were not observed",
            transform=axes[0].transAxes,
            ha="center",
        )

    axes[0].set_title(
        "Observed Retry Waiting"
    )

    axes[0].set_xlabel(
        "Attempt transition"
    )

    axes[0].set_ylabel(
        "Median observed interval (seconds)"
    )

    axes[0].grid(
        axis="y"
    )

    retry_trials = fault_report[
        "retry_trials"
    ]

    exhaustion_values = [
        milliseconds_to_seconds(
            trial["retry_exhaustion_ms"]
        )

        for trial in retry_trials
    ]

    bars = axes[1].bar(
        [
            str(trial["trial"])

            for trial in retry_trials
        ],
        exhaustion_values,
        color=SUCCESS_COLOR,
        width=0.55,
    )

    axes[1].bar_label(
        bars,
        labels=[
            f"{value:.2f}s"

            for value in exhaustion_values
        ],
        padding=4,
    )

    axes[1].set_ylim(
        0,
        max(exhaustion_values) * 1.2,
    )

    axes[1].set_title(
        "Retry Exhaustion Duration"
    )

    axes[1].set_xlabel(
        "Trial"
    )

    axes[1].set_ylabel(
        "Submission to FAILED (seconds)"
    )

    axes[1].grid(
        axis="y"
    )

    save_figure(
        figure,
        output_directory,
        "retry_performance.png",
    )


# ==========================================================
# CONSOLIDATED SUMMARY GENERATION
# ==========================================================

def generate_consolidated_summary(
    preliminary_baseline: dict | None,
    scalability_report: dict,
    fault_report: dict,
    samples_by_worker: dict[int, list[float]],
) -> dict:

    return {
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),

        "matplotlib_version": matplotlib.__version__,

        "preliminary_baseline": preliminary_baseline,

        "scalability": {
            "configuration": (
                scalability_report["configuration"]
            ),

            "environment": (
                scalability_report["environment"]
            ),

            "results": scalability_report["results"],

            "raw_sample_counts": {
                str(workers): len(samples)

                for workers, samples
                in samples_by_worker.items()
            },
        },

        "fault_tolerance": {
            "configuration": (
                fault_report["configuration"]
            ),

            "environment": (
                fault_report["environment"]
            ),

            "fault_configuration": (
                fault_report["fault_configuration"]
            ),

            "summary": fault_report["summary"],

            "final_queue_stats": (
                fault_report["final_queue_stats"]
            ),
        },
    }


# ==========================================================
# MARKDOWN PERFORMANCE REPORT
# ==========================================================

def generate_markdown_report(
    summary: dict,
    output_directory: Path,
) -> None:

    scalability = summary[
        "scalability"
    ]

    configuration = scalability[
        "configuration"
    ]

    environment = scalability[
        "environment"
    ]

    results = sorted(
        scalability["results"],
        key=lambda row: row["workers"],
    )

    best = max(
        results,

        key=lambda row: row[
            "median_throughput_jobs_per_sec"
        ],
    )

    total_jobs = sum(
        row["total_jobs"]

        for row in results
    )

    successful_jobs = sum(
        row["successful_jobs"]

        for row in results
    )

    fault = summary[
        "fault_tolerance"
    ]

    fault_summary = fault[
        "summary"
    ]

    recovery = fault_summary[
        "crash_recovery_metrics"
    ]

    lines = [
        "# Distributed Task Queue — Performance Report",

        "",

        "## Experimental setup",

        "",

        "- Workload: closed-loop synthetic sleep tasks.",

        f"- Worker configurations: "
        f"{configuration['worker_counts']}.",

        f"- Repetitions: "
        f"{configuration['repetitions']} per configuration.",

        f"- Jobs per run: "
        f"{configuration['jobs_per_run']:,}.",

        f"- Total measured jobs: {total_jobs:,}.",

        f"- Successful measured jobs: {successful_jobs:,}.",

        f"- Client concurrency: "
        f"{configuration['concurrency']}.",

        f"- Task duration: "
        f"{configuration['sleep_seconds']} seconds.",

        f"- Docker logical CPUs: "
        f"{environment['docker_cpu_count']}.",

        f"- Docker memory: "
        f"{environment['docker_memory_bytes'] / 1024**3:.2f} GiB.",

        f"- Scalability commit: "
        f"`{environment['git_commit']}`.",

        f"- Fault benchmark commit: "
        f"`{fault['environment']['git_commit']}`.",

        f"- Python: "
        f"{environment['container_python_version']}.",

        f"- Redis: {environment['redis_version']}.",

        "",

        "## Scalability results",

        "",

        "| Workers | Median throughput (jobs/sec) "
        "| Speedup | Efficiency | P95 latency (ms) |",

        "|---:|---:|---:|---:|---:|",
    ]

    for row in results:

        lines.append(
            f"| {row['workers']} "
            f"| {row['median_throughput_jobs_per_sec']:.3f} "
            f"| {row['speedup']:.3f}x "
            f"| {row['scaling_efficiency_percent']:.2f}% "
            f"| {row['median_end_to_end_p95_ms']:.3f} |"
        )

    lines.extend(
        [
            "",

            f"Highest median throughput: "
            f"**{best['median_throughput_jobs_per_sec']:.3f} "
            f"jobs/sec** with {best['workers']} workers.",

            "",

            "![Throughput scalability](throughput.png)",

            "",

            "![Scaling efficiency](scaling_efficiency.png)",

            "",

            "## Latency analysis",

            "",

            "![Latency percentiles](latency_percentiles.png)",

            "",

            "![Queue and execution latency](queue_and_execution.png)",

            "",

            "![Empirical latency distribution](latency_cdf.png)",

            "",

            "The percentile chart uses the median of repeated-run "
            "percentiles. The empirical CDF pools successful raw "
            "samples for each worker configuration.",

            "",

            "## Fault-tolerance results",

            "",

            f"- Worker crash trials: "
            f"{fault_summary['crash_trials']}.",

            f"- Successfully recovered jobs: "
            f"{fault_summary['successful_recoveries']}.",

            f"- Recovery success rate: "
            f"{fault_summary['recovery_success_rate_percent']:.2f}%.",

            f"- Median observed job recovery latency: "
            f"{format_metric(recovery['job_recovery_ms']['median_ms'])} ms.",

            f"- Median crash-to-completion latency: "
            f"{format_metric(recovery['crash_to_completion_ms']['median_ms'])} ms.",

            f"- Retry exhaustion trials: "
            f"{fault_summary['retry_trials']}.",

            f"- Successful retry validations: "
            f"{fault_summary['successful_retry_validations']}.",

            f"- Median retry exhaustion latency: "
            f"{format_metric(fault_summary['retry_exhaustion_metrics']['median_ms'])} ms.",

            "",

            "![Worker crash recovery](crash_recovery.png)",

            "",

            "![Retry performance](retry_performance.png)",

            "",

            "## Limitations",

            "",

            "- Measurements represent a synthetic, sleep-based workload.",

            "- Experiments were conducted using containers on one host.",

            "- API polling contributes to observed end-to-end latency.",

            "- Throughput error bars show observed minimum and maximum, "
            "not confidence intervals.",

            "- Fault recovery timings include observation and "
            "container orchestration overhead.",

            "- Fault benchmark results use a limited number of trials.",

            "- These results do not establish exactly-once delivery "
            "or CPU-bound performance.",

            "",

            "## Reproduce the visualizations",

            "",

            "```bash",

            "python -m pip install -r requirements-benchmark.txt",

            "python scripts/generate_benchmark_report.py",

            "```",

            "",

            "The formal scalability and fault benchmark reports, "
            "including the original per-run raw samples, "
            "must exist under `artifacts/benchmarks/`.",

            "",
        ]
    )

    destination = (
        output_directory / "README.md"
    )

    destination.write_text(
        "\n".join(lines),
        encoding="utf-8",
    )

    print(
        "[PASS] Generated README.md"
    )


# ==========================================================
# COMMAND-LINE CONFIGURATION
# ==========================================================

def parse_arguments() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Generate Distributed Task Queue "
            "performance visualizations"
        )
    )

    parser.add_argument(
        "--scalability-report",
        type=Path,
        default=None,
    )

    parser.add_argument(
        "--fault-report",
        type=Path,
        default=None,
    )

    parser.add_argument(
        "--output-directory",
        type=Path,
        default=DEFAULT_OUTPUT_DIRECTORY,
    )

    return parser.parse_args()


# ==========================================================
# MAIN ENTRY POINT
# ==========================================================

def main() -> int:

    args = parse_arguments()

    print(
        "\nDISTRIBUTED TASK QUEUE - PERFORMANCE REPORT"
    )

    scalability_report_path = (
        args.scalability_report

        or select_latest_valid_report(
            BENCHMARK_ROOT / "scalability",
            "summary.json",
            validate_scalability_report,
        )
    )

    fault_report_path = (
        args.fault_report

        or select_latest_valid_report(
            BENCHMARK_ROOT / "fault_tolerance",
            "report.json",
            validate_fault_report,
        )
    )

    scalability_report = read_json(
        scalability_report_path
    )

    fault_report = read_json(
        fault_report_path
    )

    validate_scalability_report(
        scalability_report
    )

    validate_fault_report(
        fault_report
    )

    print(
        f"\nScalability report: {scalability_report_path}"
    )

    print(
        f"Fault report: {fault_report_path}"
    )

    preliminary_baseline = (
        find_preliminary_baseline()
    )

    samples_by_worker = load_latency_samples(
        scalability_report_path,
        scalability_report,
    )

    print(
        "\nLoaded raw latency samples:"
    )

    for workers, samples in sorted(
        samples_by_worker.items()
    ):

        print(
            f"{workers} workers: "
            f"{len(samples):,} samples"
        )

    output_directory = (
        args.output_directory
    )

    output_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    configure_plot_style()

    results = sorted(
        scalability_report["results"],
        key=lambda row: row["workers"],
    )

    plot_throughput(
        results,
        output_directory,
    )

    plot_scaling_efficiency(
        results,
        output_directory,
    )

    plot_latency_percentiles(
        results,
        output_directory,
    )

    plot_queue_and_execution(
        results,
        output_directory,
    )

    plot_latency_cdf(
        samples_by_worker,
        output_directory,
    )

    plot_crash_recovery(
        fault_report,
        output_directory,
    )

    plot_retry_performance(
        fault_report,
        output_directory,
    )

    summary = generate_consolidated_summary(
        preliminary_baseline,
        scalability_report,
        fault_report,
        samples_by_worker,
    )

    summary_path = (
        output_directory
        / "benchmark_summary.json"
    )

    summary_path.write_text(
        json.dumps(
            summary,
            indent=4,
        ),
        encoding="utf-8",
    )

    print(
        "[PASS] Generated benchmark_summary.json"
    )

    generate_markdown_report(
        summary,
        output_directory,
    )

    print(
        "\nPERFORMANCE REPORT GENERATED SUCCESSFULLY"
    )

    print(
        f"Output directory: {output_directory.resolve()}"
    )

    return 0


if __name__ == "__main__":

    raise SystemExit(main())