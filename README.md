# Distributed Task Queue

[![CI/CD](https://github.com/jaybhagat1804/distributed-task-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/jaybhagat1804/distributed-task-queue/actions/workflows/ci.yml)

[![Release](https://img.shields.io/badge/Release-v1.0.0-blue)](https://github.com/jaybhagat1804/distributed-task-queue/releases/tag/v1.0.0)

![Python](https://img.shields.io/badge/Python-3.14-blue)
![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688)
![Redis](https://img.shields.io/badge/Redis-Task%20Queue-red)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED)

A fault-tolerant, horizontally scalable distributed task processing
system built using Python, FastAPI and Redis.

The system supports asynchronous job execution, distributed workers,
atomic job ownership, automatic retries, delayed scheduling,
worker crash recovery, dead-letter queues, real-time monitoring
and containerized deployment.

## Performance Highlights

| Metric | Measured Result |
|---|---:|
| Total measured scalability benchmark jobs | 12,000 |
| Benchmark success rate | 100% |
| Single-worker throughput | 9.673 jobs/sec |
| Eight-worker throughput | 58.070 jobs/sec |
| Throughput speedup | 6.003x |
| Throughput improvement | 500.33% |
| Four-worker scaling efficiency | 98.37% |
| Eight-worker scaling efficiency | 75.04% |
| P95 end-to-end latency reduction | 75.28% |

These measurements were obtained using a controlled closed-loop
benchmark with 100 ms sleep tasks, 16 concurrent clients,
three repetitions per worker configuration and 1,000 measured
jobs per run.

All workers were deployed as separate containers on a single
Docker/WSL2 host.

## Key Features

### Distributed Task Processing

- Asynchronous task submission through REST APIs.
- Multiple independently running worker processes.
- Horizontal worker scaling.
- Redis-backed task storage and queue management.
- Atomic state transitions using Lua scripts.

### Reliability and Fault Tolerance

- Worker registration and heartbeat monitoring.
- Lease-based job ownership.
- Unique execution claim tokens.
- Detection of crashed or unavailable workers.
- Automatic recovery of interrupted jobs.
- Configurable retry policies.
- Delayed retry scheduling.
- Dead-letter queue for permanently failed jobs.
- Administrative redrive of failed jobs.

### Observability

- Web-based monitoring dashboard.
- Worker health and registration information.
- Job lifecycle monitoring.
- Queue statistics.
- Structured application logging.
- API health and readiness endpoints.

### Security

- Request validation.
- Request body size restrictions.
- Security response headers.
- Administrative token protection for dead-letter queue operations.
- Redis ACL-based authentication in hardened deployment.
- Runtime secret management.
- Non-root application containers.
- Read-only container filesystems in hardened deployment.
- Linux capability restrictions and container resource limits.
- Private Redis networking in hardened deployment.

### Testing and Deployment

- Unit and integration tests.
- Concurrent execution testing.
- Worker crash recovery testing.
- Redis failure and recovery testing.
- Browser-based dashboard testing using Playwright.
- Automated coverage quality gates.
- Docker and Docker Compose deployment.
- GitHub Actions continuous integration.
- Reproducible performance and fault-tolerance benchmarks.

## System Architecture

```mermaid
flowchart TD
    Client[Client / Dashboard]
    API[FastAPI REST API]

    Redis[(Redis)]

    Worker1[Worker 1]
    Worker2[Worker 2]
    WorkerN[Worker N]

    Scheduler[Retry Scheduler]
    Reaper[Failure Recovery Reaper]

    Client <--> API
    API <--> Redis

    Redis <--> Worker1
    Redis <--> Worker2
    Redis <--> WorkerN

    Scheduler <--> Redis
    Reaper <--> Redis
```

The API accepts and validates task requests before storing them
in Redis.

Workers independently claim and execute tasks while maintaining
their ownership through heartbeat and lease mechanisms.

The scheduler promotes delayed jobs when they become eligible
for execution.

The reaper detects unavailable workers and recovers interrupted
jobs without allowing stale workers to acknowledge executions
they no longer own.

For additional details, see the
[Architecture Documentation](docs/architecture.md).

## Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python 3.14 |
| REST API | FastAPI |
| ASGI Server | Uvicorn |
| Validation | Pydantic |
| Queue and Job Storage | Redis |
| Atomic Operations | Redis Lua Scripts |
| Dashboard | HTML, CSS, JavaScript |
| Testing | Pytest |
| Browser Testing | Playwright |
| Coverage Analysis | Coverage.py / pytest-cov |
| Benchmark Visualization | Matplotlib |
| Containerization | Docker |
| Service Orchestration | Docker Compose |
| Continuous Integration | GitHub Actions |
| Development Environment | Ubuntu / WSL2 |

## Quick Start

### Prerequisites

- Git
- Docker Engine or Docker Desktop
- Docker Compose V2
- Internet access for initial image downloads

For native development, Python 3.14 and Redis are also required.

### Clone the Repository

```bash
git clone https://github.com/jaybhagat1804/distributed-task-queue.git
cd distributed-task-queue
```

### Build the Application Image

```bash
docker compose build api
```

### Start the Distributed System

```bash
docker compose up -d --wait
```

### Verify Running Services

```bash
docker compose ps
```

The deployment includes:

- API service
- Redis server
- Worker service
- Retry scheduler
- Failure recovery reaper

### Access the Application

| Resource | URL |
|---|---|
| Swagger API Documentation | http://localhost:8001/docs |
| OpenAPI Specification | http://localhost:8001/openapi.json |
| Monitoring Dashboard | http://localhost:8001/dashboard/ |
| Health Endpoint | http://localhost:8001/health |
| Readiness Endpoint | http://localhost:8001/ready |

## Submit Your First Job

```bash
curl -X POST http://localhost:8001/jobs \
    -H "Content-Type: application/json" \
    -d '{"type":"add","data":{"a":10,"b":20}}'
```

The API returns an identifier for the submitted job.

Use the returned identifier to retrieve the job:

```bash
curl http://localhost:8001/jobs/<JOB_ID>
```

The worker executes the addition asynchronously and stores
the result in Redis.

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING

    PENDING --> RUNNING: Worker claims job

    RUNNING --> DONE: Successful execution

    RUNNING --> PENDING: Retry scheduled

    RUNNING --> PENDING: Worker crash recovery

    RUNNING --> FAILED: Attempts exhausted

    DONE --> [*]
    FAILED --> [*]
```

Jobs that exhaust their configured retry attempts are added
to the dead-letter queue.

Administrators can redrive a failed job, creating a new
job with an independent execution lifecycle while preserving
the original failed job.

## Horizontal Scaling

Increase the number of workers:

```bash
docker compose up -d --scale worker=4 --no-build --wait
```

Verify the running worker containers:

```bash
docker compose ps worker
```

The API, Redis, scheduler and reaper remain shared across
the worker containers.

## Performance Evaluation

The scalability experiment evaluated 1, 2, 4 and 8 workers.

Each configuration was evaluated using three runs of
1,000 measured jobs.

| Workers | Jobs/sec | Speedup | Scaling Efficiency | P95 Latency |
|---:|---:|---:|---:|---:|
| 1 | 9.673 | 1.000x | 100.00% | 1725.65 ms |
| 2 | 19.215 | 1.986x | 99.32% | 905.81 ms |
| 4 | 38.063 | 3.935x | 98.37% | 485.74 ms |
| 8 | 58.070 | 6.003x | 75.04% | 426.50 ms |

### Throughput Scaling

![Throughput Scaling](docs/benchmarks/throughput.png)

### End-to-End Latency

![Latency Percentiles](docs/benchmarks/latency_percentiles.png)

### Scaling Efficiency

![Scaling Efficiency](docs/benchmarks/scaling_efficiency.png)

### Fault-Tolerance Evaluation

The fault-tolerance benchmark evaluates:

- Worker crash detection.
- Recovery of abandoned jobs.
- Job completion by replacement workers.
- Retry scheduling.
- Retry exhaustion and permanent failure.

![Crash Recovery Benchmark](docs/benchmarks/crash_recovery.png)

See the [Complete Benchmark Report](docs/benchmarks/README.md)
for experimental methodology, additional graphs, measured
fault-tolerance results and reproducibility instructions.

## API Reference

The system provides REST APIs for:

- Job submission and retrieval.
- Job filtering.
- Queue statistics.
- Worker monitoring.
- Job monitoring.
- Health and readiness checks.
- Dead-letter queue administration.

See the [API Documentation](docs/api.md) for usage examples.

Interactive API documentation is available at `/docs`.

## Testing and Quality Assurance

Run the automated project validation:

```bash
python scripts/validate_project.py
```

The validation process includes:

- Dependency consistency checks.
- Regression testing.
- Statement coverage analysis.
- Branch coverage analysis.
- Overall coverage analysis.
- Automated quality gates.

### Release Validation Results

| Metric | Result |
|---|---:|
| Total regression tests | 322 |
| Passed regression tests | 322 |
| Failed regression tests | 0 |
| Statement coverage | 93.75% |
| Branch coverage | 80.79% |
| Overall coverage | 91.06% |
| Secure deployment validation | Passed |

All configured project quality gates were satisfied
during release validation.

Validation reports are generated under:

```text
artifacts/validation/
```

These reports include machine-readable coverage results,
HTML coverage reports and JUnit test reports.

## Continuous Integration

The GitHub Actions pipeline automates:

1. Dependency installation.
2. Regression testing.
3. Coverage quality gates.
4. Docker image building.
5. Containerized deployment testing.
6. Fault-tolerance validation.
7. Validation report artifact collection.

Docker image publication is supported as an optional
workflow operation.

See the [GitHub Actions workflow](.github/workflows/ci.yml).

## Hardened Deployment

The project provides a separate security-hardened
Docker Compose configuration.

It includes Redis authentication, runtime secrets,
non-root application containers, read-only filesystems,
restricted capabilities and resource limits.

See the [Deployment Documentation](docs/deployment.md)
for native, standard Docker and hardened deployment instructions.

## Project Structure

```text
distributed-task-queue/
├── api/             # REST API and request validation
├── common/          # Shared queue, storage and reliability logic
├── worker/          # Task execution and heartbeat management
├── scheduler/       # Delayed job scheduling
├── reaper/          # Worker failure detection and recovery
├── dashboard/       # Monitoring web interface
├── benchmarks/      # Benchmark workload implementation
├── scripts/         # Validation and automation utilities
├── tests/           # Automated test suites
├── docs/            # Technical documentation
├── .github/         # Continuous integration workflows
├── Dockerfile
├── compose.yaml
└── compose.secure.yaml
```

## Reliability Guarantees and Limitations

- The system is designed around at-least-once task execution.
- Interrupted jobs may be executed again after recovery.
- Ownership checks prevent stale workers from incorrectly
  acknowledging jobs.
- Tasks with external side effects should be designed to
  support idempotent execution.
- The deployment currently uses a single Redis instance.
- Redis replication and automatic failover are not implemented.
- Redis AOF persistence improves durability but does not
  guarantee zero data loss during abrupt host failures.
- Benchmark results represent a controlled, single-host
  experiment rather than a production workload.
- The hardened deployment is not a substitute for TLS,
  network-level protection or general-purpose API authentication.

## Future Enhancements

- Redis replication and high availability.
- Priority-based task scheduling.
- Task cancellation.
- Application-level idempotency keys.
- Distributed tracing.
- Prometheus metrics and Grafana integration.
- Multi-host deployment and Kubernetes orchestration.
- CPU-intensive and mixed-workload benchmarking.
- Adaptive worker autoscaling.
- General-purpose API authentication and rate limiting.

## Documentation

- [System Architecture](docs/architecture.md)
- [API Reference](docs/api.md)
- [Deployment Guide](docs/deployment.md)
- [Performance and Fault-Tolerance Benchmarks](docs/benchmarks/README.md)
- [Project Changelog](CHANGELOG.md)

## Author

**Jay Bhagat**

M.Tech Computer Science and Engineering  
International Institute of Information Technology Bangalore (IIIT-B)

Developed as a systems engineering project focusing on
distributed systems, backend engineering, concurrency,
reliability and performance evaluation.