# API Reference

## 1. Base URLs

| Deployment | Base URL |
|---|---|
| Native development | `http://localhost:8000` |
| Standard Docker | `http://localhost:8001` |
| Hardened Docker | `http://localhost:8002` |

Interactive API documentation is available at:

```text
/docs
```

The machine-readable OpenAPI specification is available at:

```text
/openapi.json
```

The generated OpenAPI specification is authoritative
for exact request schemas, response schemas and optional
query parameters.

## 2. Job Management

| Method | Endpoint | Description |
|---|---|---|
| POST | `/jobs` | Submit a new job |
| GET | `/jobs` | List available jobs |
| GET | `/jobs/{job_id}` | Retrieve a specific job |

### Submit an Addition Task

```bash
curl -X POST http://localhost:8001/jobs \
    -H "Content-Type: application/json" \
    -d '{"type":"add","data":{"a":10,"b":20}}'
```

The API returns a job identifier after accepting
the request.

The task is subsequently executed by a worker.

Expected successful task result: `30`.

### Submit a Sleep Task

```bash
curl -X POST http://localhost:8001/jobs \
    -H "Content-Type: application/json" \
    -d '{"type":"sleep","data":{"seconds":1}}'
```

This task is useful for observing job scheduling,
worker execution and concurrency behavior.

### Retrieve a Job

```bash
curl http://localhost:8001/jobs/<JOB_ID>
```

Replace `<JOB_ID>` with the returned job identifier.

### List Jobs

```bash
curl http://localhost:8001/jobs
```

### Filter Jobs by Status

```bash
curl "http://localhost:8001/jobs?status=PENDING"
```

```bash
curl "http://localhost:8001/jobs?status=RUNNING"
```

```bash
curl "http://localhost:8001/jobs?status=DONE"
```

```bash
curl "http://localhost:8001/jobs?status=FAILED"
```

Status filter values are case-sensitive.

Use uppercase values as defined by the job status
enumeration.

## 3. Job States

| State | Description |
|---|---|
| PENDING | Job is awaiting execution or retry eligibility |
| RUNNING | Job is owned by a worker for execution |
| DONE | Job completed successfully |
| FAILED | Job permanently failed |

## 4. Health and Readiness

### Health

```bash
curl http://localhost:8001/health
```

The health endpoint indicates whether the API
process is responding.

### Readiness

```bash
curl http://localhost:8001/ready
```

The readiness endpoint checks whether the application
can use its required infrastructure.

When Redis is unavailable, the API can remain alive
while readiness reports failure.

## 5. Monitoring APIs

| Method | Endpoint | Description |
|---|---|---|
| GET | `/stats` | General queue statistics |
| GET | `/monitoring/stats` | Dashboard statistics |
| GET | `/monitoring/workers` | Worker monitoring information |
| GET | `/monitoring/jobs` | Job monitoring information |

### Queue Statistics

```bash
curl http://localhost:8001/stats
```

### Worker Monitoring

```bash
curl http://localhost:8001/monitoring/workers
```

### Job Monitoring

```bash
curl http://localhost:8001/monitoring/jobs
```

### Monitoring Dashboard

Open:

```text
http://localhost:8001/dashboard/
```

The dashboard provides a visual interface for monitoring
workers, jobs and queue statistics.

## 6. Dead-Letter Queue

The dead-letter queue stores information about jobs that
have exhausted their execution attempts.

Administrative access is protected by an administration
token when configured.

| Method | Endpoint | Description |
|---|---|---|
| GET | `/dlq` | Retrieve failed job information |
| POST | `/dlq/{job_id}/redrive` | Redrive a permanently failed job |

### Authentication

Administrative requests use the following header:

```text
X-DTQ-Admin-Token
```

The token must be configured before performing
administrative operations.

Do not commit administration tokens or expose them
in application logs.

### Retrieve Failed Jobs

Set `DTQ_ADMIN_TOKEN` in your local shell using a secure
source before running the following request.

```bash
printf 'header = "X-DTQ-Admin-Token: %s"\n' \
    "$DTQ_ADMIN_TOKEN" |
    curl --config - http://localhost:8002/dlq
```

### Redrive a Failed Job

```bash
printf 'header = "X-DTQ-Admin-Token: %s"\n' \
    "$DTQ_ADMIN_TOKEN" |
    curl --config - -X POST \
    http://localhost:8002/dlq/<JOB_ID>/redrive
```

Redriving a failed job creates a new job instead of
overwriting the original failed job.

The new job has its own execution attempts and lifecycle.

Remove the token from the shell environment when finished:

```bash
unset DTQ_ADMIN_TOKEN
```

## 7. HTTP Errors

Depending on the endpoint and failure condition,
responses can include the following status codes.

| Status Code | Meaning |
|---:|---|
| 200 | Successful retrieval |
| 202 | Job accepted for asynchronous execution |
| 403 | Administrative access rejected |
| 404 | Requested resource not found |
| 413 | Request body exceeds permitted size |
| 422 | Request validation failed |
| 503 | Required service or administration configuration unavailable |

Clients should inspect the HTTP status code and
response body before interpreting the result.

## 8. OpenAPI Specification

Download the current OpenAPI specification:

```bash
curl -fsS http://localhost:8001/openapi.json \
    -o openapi.json
```

Use the specification to inspect all supported endpoints,
parameters and response models.

The API is implemented using FastAPI and Pydantic
for request validation and schema generation.