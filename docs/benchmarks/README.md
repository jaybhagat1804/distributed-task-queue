# Distributed Task Queue — Performance Report

## Experimental setup

- Workload: closed-loop synthetic sleep tasks.
- Worker configurations: [1, 2, 4, 8].
- Repetitions: 3 per configuration.
- Jobs per run: 1,000.
- Total measured jobs: 12,000.
- Successful measured jobs: 12,000.
- Client concurrency: 16.
- Task duration: 0.1 seconds.
- Docker logical CPUs: 16.
- Docker memory: 7.60 GiB.
- Scalability commit: `6730cc2bbf051bd34128646d1da27cb8bb3edd9f`.
- Fault benchmark commit: `f008832ef022a2621a91d0ce0d2bac9e9baddf85`.
- Python: Python 3.14.11.
- Redis: Redis server v=7.4.12 sha=00000000:0 malloc=jemalloc-5.3.0 bits=64 build=97c9b7ac751c8f00.

## Scalability results

| Workers | Median throughput (jobs/sec) | Speedup | Efficiency | P95 latency (ms) |
|---:|---:|---:|---:|---:|
| 1 | 9.673 | 1.000x | 100.00% | 1725.646 |
| 2 | 19.215 | 1.986x | 99.32% | 905.807 |
| 4 | 38.063 | 3.935x | 98.37% | 485.741 |
| 8 | 58.070 | 6.003x | 75.04% | 426.503 |

Highest median throughput: **58.070 jobs/sec** with 8 workers.

![Throughput scalability](throughput.png)

![Scaling efficiency](scaling_efficiency.png)

## Latency analysis

![Latency percentiles](latency_percentiles.png)

![Queue and execution latency](queue_and_execution.png)

![Empirical latency distribution](latency_cdf.png)

The percentile chart uses the median of repeated-run percentiles. The empirical CDF pools successful raw samples for each worker configuration.

## Fault-tolerance results

- Worker crash trials: 5.
- Successfully recovered jobs: 5.
- Recovery success rate: 100.00%.
- Median observed job recovery latency: 9865.295 ms.
- Median crash-to-completion latency: 22716.861 ms.
- Retry exhaustion trials: 5.
- Successful retry validations: 5.
- Median retry exhaustion latency: 8541.029 ms.

![Worker crash recovery](crash_recovery.png)

![Retry performance](retry_performance.png)

## Limitations

- Measurements represent a synthetic, sleep-based workload.
- Experiments were conducted using containers on one host.
- API polling contributes to observed end-to-end latency.
- Throughput error bars show observed minimum and maximum, not confidence intervals.
- Fault recovery timings include observation and container orchestration overhead.
- Fault benchmark results use a limited number of trials.
- These results do not establish exactly-once delivery or CPU-bound performance.

## Reproduce the visualizations

```bash
python -m pip install -r requirements-benchmark.txt
python scripts/generate_benchmark_report.py
```

The formal scalability and fault benchmark reports, including the original per-run raw samples, must exist under `artifacts/benchmarks/`.
