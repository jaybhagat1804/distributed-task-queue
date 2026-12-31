# Deployment Guide

## 1. Deployment Options

The project supports three deployment modes.

| Mode | API Port | Intended Usage |
|---|---:|---|
| Native Python | 8000 | Development and debugging |
| Standard Docker Compose | 8001 | Local deployment and benchmarking |
| Hardened Docker Compose | 8002 | Security-hardened local deployment |

## 2. Native Development Setup

### Prerequisites

- Python 3.14
- Redis server
- Redis CLI
- Git
- Linux, macOS or WSL2

### Create a Virtual Environment

```bash
python3.14 -m venv .venv
```

Activate the environment:

```bash
source .venv/bin/activate
```

Install application dependencies:

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Install development dependencies using the
repository's development requirements file, if provided:

```bash
if [ -f requirements-dev.txt ]; then
    python -m pip install -r requirements-dev.txt
fi
```

### Configure the Environment

```bash
test -f .env || cp .env.example .env
```

Review the configuration values in `.env`.

Do not commit local environment files containing
sensitive settings.

### Start Redis

```bash
redis-server
```

If Redis is already running as a system service,
starting another instance is unnecessary.

Verify connectivity:

```bash
redis-cli ping
```

Expected response:

```text
PONG
```

### Start the API

In a separate terminal:

```bash
source .venv/bin/activate

python -m uvicorn api.main:app \
    --host 0.0.0.0 \
    --port 8000
```

### Start the Worker

In another terminal:

```bash
source .venv/bin/activate
python -m worker.main
```

### Start the Scheduler

```bash
source .venv/bin/activate
python -m scheduler.main
```

### Start the Reaper

```bash
source .venv/bin/activate
python -m reaper.main
```

Run each long-lived service in its own terminal
from the project root directory.

### Access the Application

```text
http://localhost:8000/docs
http://localhost:8000/dashboard/
```

If Windows cannot access a WSL-hosted native API
through localhost, inspect the WSL IP address:

```bash
hostname -I
```

Use the appropriate WSL IP address with port 8000.

## 3. Standard Docker Deployment

### Prerequisites

- Docker Engine or Docker Desktop
- Docker Compose V2
- WSL integration when developing on Windows

Verify Docker:

```bash
docker --version
docker compose version
docker info
```

### Build the Application Image

```bash
docker compose build api
```

### Start the Deployment

```bash
docker compose up -d --wait
```

### Inspect Running Services

```bash
docker compose ps
```

### Verify Application Health

```bash
curl -fsS http://localhost:8001/health
curl -fsS http://localhost:8001/ready
```

### Inspect Service Logs

```bash
docker compose logs -f api
```

```bash
docker compose logs -f worker
```

```bash
docker compose logs -f scheduler
```

```bash
docker compose logs -f reaper
```

### Scale Worker Services

```bash
docker compose up -d \
    --scale worker=4 \
    --no-build \
    --wait
```

Verify:

```bash
docker compose ps worker
```

### Stop the Deployment

```bash
docker compose down
```

This removes the deployment containers and networks
while retaining named data volumes.

Do not use `docker compose down -v` unless you
intentionally want to delete the project's stored data.

## 4. Hardened Docker Deployment

The hardened deployment uses a separate Compose
configuration:

```text
compose.secure.yaml
```

### Initialize Runtime Secrets

On the first deployment:

```bash
python scripts/init_deployment_secrets.py
```

The generated secrets must remain outside version control.

Preserve existing deployment secrets when restarting
an established deployment.

### Build the Hardened Application

```bash
docker compose -f compose.secure.yaml build api
```

### Start the Hardened Deployment

```bash
docker compose -f compose.secure.yaml up -d --wait
```

### Verify Running Services

```bash
docker compose -f compose.secure.yaml ps
```

### Verify Health and Readiness

```bash
curl -fsS http://localhost:8002/health
```

```bash
curl -fsS http://localhost:8002/ready
```

### Access the Hardened Dashboard

```text
http://localhost:8002/dashboard/
```

### Inspect Hardened Deployment Logs

```bash
docker compose -f compose.secure.yaml logs -f
```

### Stop the Hardened Deployment

```bash
docker compose -f compose.secure.yaml down
```

The named Redis data volume is retained.

## 5. Hardened Deployment Controls

| Control | Purpose |
|---|---|
| Redis ACL authentication | Restrict Redis access |
| Redis key namespace restriction | Limit access to application keys |
| Runtime secret files | Avoid embedding credentials in images |
| Non-root application users | Reduce operating system privileges |
| Read-only application filesystems | Prevent unauthorized filesystem changes |
| Capability restrictions | Reduce available Linux privileges |
| No-new-privileges | Prevent privilege escalation |
| Memory limits | Restrict container memory usage |
| CPU limits | Restrict container CPU usage |
| PID limits | Restrict process creation |
| Private Redis networking | Prevent direct host access to Redis |
| Loopback API binding | Restrict direct external API access |

The standard deployment uses Redis 7.4.

The hardened deployment uses Redis 8.4.

The hardened Redis configuration uses append-only
file persistence with periodic synchronization.

## 6. Persistence

Redis data is stored in a Docker named volume.

The deployment uses append-only file persistence
to preserve job records across ordinary container
recreation and restart operations.

Persistence does not guarantee zero data loss during
an abrupt host failure or storage failure.

For important data, a separate backup and recovery
strategy is required.

## 7. Project Validation

Activate the virtual environment:

```bash
source .venv/bin/activate
```

Ensure project test dependencies and browser-testing
dependencies are installed.

Install Chromium for Playwright:

```bash
python -m playwright install --with-deps chromium
```

Run the project validation:

```bash
python scripts/validate_project.py
```

The validation script runs regression tests and
checks coverage quality gates.

## 8. Secure Deployment Validation

```bash
python scripts/validate_secure_deployment.py
```

The secure deployment validator creates an isolated
temporary deployment to test:

- Redis authentication.
- Redis ACL authorization.
- Container security restrictions.
- API and monitoring availability.
- Normal task execution.
- Retry exhaustion.
- Dead-letter queue operations.
- Worker crash recovery.
- Redis availability and persistence.

The validator removes its temporary environment
after execution.

## 9. Benchmarking

### Baseline Benchmark

```bash
python scripts/run_benchmark.py \
    --workers 1 \
    --jobs 200 \
    --warmup 20 \
    --concurrency 16 \
    --sleep-seconds 0.1 \
    --poll-interval 0.1
```

### Scalability Benchmark

```bash
python scripts/run_scalability_benchmark.py \
    --workers 1 2 4 8 \
    --repetitions 3 \
    --jobs 1000 \
    --warmup 32 \
    --concurrency 16 \
    --sleep-seconds 0.1 \
    --poll-interval 0.1
```

### Fault-Tolerance Benchmark

```bash
python scripts/run_fault_tolerance_benchmark.py
```

### Generate Benchmark Documentation

Install visualization dependencies:

```bash
python -m pip install -r requirements-benchmark.txt
```

Generate the report:

```bash
python scripts/generate_benchmark_report.py
```

Benchmark artifacts are stored under:

```text
artifacts/benchmarks/
```

Generated graphical documentation is stored under:

```text
docs/benchmarks/
```

## 10. Troubleshooting

### API Connection Refused

Check whether services are running:

```bash
docker compose ps
```

Inspect the API logs:

```bash
docker compose logs --tail=100 api
```

Verify the correct deployment port.

### Redis Connection Failure

For native development:

```bash
redis-cli ping
```

For standard container deployment:

```bash
docker compose logs --tail=100 redis
```

For hardened deployment:

```bash
docker compose -f compose.secure.yaml \
    logs --tail=100 redis
```

### Jobs Remaining in PENDING

Check that at least one worker is running.

```bash
docker compose ps worker
docker compose logs --tail=100 worker
```

Inspect scheduler logs if delayed jobs are not
becoming eligible for execution.

### Worker Crash Recovery

Check reaper logs:

```bash
docker compose logs --tail=100 reaper
```

Recovery may require heartbeat expiration and the
subsequent reaper inspection cycle.

### Docker Image Download Failure

Verify:

- Internet connectivity.
- Docker Desktop connectivity.
- DNS resolution.
- Proxy configuration, if applicable.
- Docker Desktop WSL integration.

### Coverage Quality Gate Failure

Inspect the generated validation coverage reports
and identify uncovered or partially covered branches.

A passing regression test suite does not automatically
guarantee that all coverage thresholds are satisfied.

## 11. Production Deployment Considerations

Before deploying this system to an externally
accessible production environment, additionally evaluate:

- TLS termination.
- General-purpose API authentication.
- Network firewall policies.
- Redis high availability.
- Backup and disaster recovery.
- Centralized logging and alerting.
- Secret rotation.
- Capacity planning.
- Idempotent task handlers.
- Dependency and container vulnerability scanning.

The hardened Docker configuration is a security-conscious
local deployment, not a complete production security
or high-availability solution.