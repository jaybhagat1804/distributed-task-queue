# System Architecture

## 1. Overview

Distributed Task Queue is a Redis-backed asynchronous
task processing system consisting of independently running
API, worker, scheduler and reaper services.

Redis acts as the shared coordination and persistence layer.

The services communicate through Redis rather than relying
on direct service-to-service task execution requests.

## 2. Component Architecture

```mermaid
flowchart TD
    Client[External Client]
    Dashboard[Monitoring Dashboard]

    API[FastAPI Service]

    subgraph Storage[Redis Coordination Layer]
        Pending[Pending Queue]
        Processing[Processing Queue]
        Delayed[Delayed Queue]
        DLQ[Dead-Letter Queue]
        Jobs[Job Records]
        Registry[Worker Registry and Heartbeats]
    end

    subgraph Execution[Execution Layer]
        W1[Worker 1]
        W2[Worker 2]
        WN[Worker N]
    end

    Scheduler[Scheduler]
    Reaper[Reaper]

    Client <--> API
    Dashboard <--> API

    API --> Pending
    API <--> Jobs
    API <--> DLQ
    Registry --> API

    Pending --> W1
    Pending --> W2
    Pending --> WN

    W1 <--> Processing
    W2 <--> Processing
    WN <--> Processing

    W1 --> Registry
    W2 --> Registry
    WN --> Registry

    W1 --> Jobs
    W2 --> Jobs
    WN --> Jobs

    W1 --> Delayed
    W2 --> Delayed
    WN --> Delayed

    W1 --> DLQ
    W2 --> DLQ
    WN --> DLQ

    Delayed --> Scheduler
    Scheduler --> Pending

    Registry --> Reaper
    Processing --> Reaper
    Reaper --> Pending
    Reaper --> Delayed
    Reaper --> DLQ
```

This diagram represents logical data flow. Related queue
and job record updates are coordinated through atomic Redis
operations where required.

## 3. Component Responsibilities

### API Service

Located in `api/`.

Responsibilities:

- Validate incoming task requests.
- Create new job records.
- Submit jobs to the pending queue.
- Retrieve job information.
- Expose monitoring information.
- Provide dead-letter queue administration.
- Serve the monitoring dashboard.
- Expose health and readiness endpoints.

The API does not execute submitted tasks directly.

### Worker Service

Located in `worker/`.

Responsibilities:

- Register a unique worker identity.
- Maintain worker heartbeats.
- Atomically claim available jobs.
- Execute registered task handlers.
- Persist successful task results.
- Schedule retries after execution failures.
- Acknowledge job completion.
- Shut down gracefully when requested.

Multiple worker processes can operate concurrently.

### Scheduler Service

Located in `scheduler/`.

Responsibilities:

- Inspect delayed jobs.
- Identify jobs eligible for execution.
- Atomically promote eligible jobs to the pending queue.
- Coordinate delayed retries.

Redis server time is used when evaluating due jobs.

### Reaper Service

Located in `reaper/`.

Responsibilities:

- Inspect registered workers.
- Detect expired worker heartbeats.
- Identify jobs abandoned by unavailable workers.
- Recover interrupted jobs.
- Remove stale worker registrations.
- Enforce execution attempt limits during recovery.

### Shared Infrastructure

Located in `common/`.

| Module | Responsibility |
|---|---|
| `config.py` | Application settings |
| `constants.py` | Redis key definitions |
| `models.py` | Job models and lifecycle states |
| `redis_client.py` | Redis connection creation |
| `queue.py` | Atomic job queue operations |
| `delayed_queue.py` | Delayed scheduling |
| `dead_letter_queue.py` | Failed job management |
| `worker_registry.py` | Worker registration and leases |
| `recovery.py` | Abandoned job recovery |
| `retry_policy.py` | Retry behavior |
| `monitoring.py` | Queue and worker statistics |

## 4. Redis Data Model

| Logical Structure | Redis Representation | Purpose |
|---|---|---|
| Pending queue | List | Jobs waiting for execution |
| Processing queue | List | Claimed jobs |
| Delayed queue | Sorted set | Jobs ordered by eligibility time |
| Job records | Hashes | Job metadata, status and results |
| Registered workers | Set | Known worker identities |
| Worker heartbeats | Expiring keys | Worker liveness detection |
| Job index | Redis index structure | Job discovery and listing |
| Dead-letter queue | Redis-backed collection | Permanently failed jobs |

The Redis key namespace is defined centrally in
`common/constants.py`.

## 5. Successful Job Execution

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Redis
    participant W as Worker

    C->>A: POST /jobs
    A->>A: Validate request
    A->>R: Atomically create and enqueue job
    R-->>A: Job created
    A-->>C: Accepted response with job ID

    W->>R: Atomically claim pending job
    R-->>W: Job and execution ownership

    W->>W: Execute task handler

    W->>R: Acknowledge result with claim token
    R->>R: Verify ownership and update job
    R-->>W: Completion acknowledged

    C->>A: GET /jobs/{job_id}
    A->>R: Retrieve job
    R-->>A: Completed job record
    A-->>C: DONE and result
```

## 6. Automatic Retry Lifecycle

```mermaid
flowchart TD
    Execute[Execute Task]
    Outcome{Execution successful?}
    Attempts{Attempts remaining?}

    Execute --> Outcome

    Outcome -->|Yes| Done[Mark DONE]
    Outcome -->|No| Attempts

    Attempts -->|Yes| Delay[Calculate Retry Delay]
    Delay --> Delayed[Delayed Queue]
    Delayed --> Scheduler[Scheduler]
    Scheduler --> Pending[Pending Queue]
    Pending --> Execute

    Attempts -->|No| Failed[Mark FAILED]
    Failed --> DLQ[Dead-Letter Queue]
```

Failed executions can be rescheduled according to the
configured retry policy.

Once the execution attempt limit is exhausted, the job
is marked as failed and retained for administration.

## 7. Worker Crash Recovery

```mermaid
sequenceDiagram
    participant W1 as Original Worker
    participant R as Redis
    participant RP as Reaper
    participant W2 as Replacement Worker

    W1->>R: Register worker and heartbeat
    W1->>R: Claim job
    R-->>W1: Job and claim token

    Note over W1: Worker crashes during execution

    Note over R: Heartbeat expires

    RP->>R: Inspect worker liveness
    RP->>R: Recover abandoned job
    R->>R: Invalidate old execution ownership

    Note over R: Job becomes eligible for execution

    W2->>R: Claim recovered job
    R-->>W2: New execution ownership
    W2->>W2: Execute task
    W2->>R: Acknowledge successful execution
    R->>R: Mark job DONE
```

Recovery is subject to the configured attempt limit
and retry scheduling behavior.

## 8. Execution Ownership

Each claimed job is associated with execution ownership
information, including a worker identity and claim token.

Completion and failure operations validate the ownership
of the current execution.

This prevents an expired or recovered execution from
overwriting the state of a newer execution.

Ownership checks are performed within atomic Redis
operations to avoid check-then-update race conditions.

## 9. Atomicity and Concurrency

Redis Lua scripts are used for operations requiring
coordinated updates across multiple Redis keys.

These include:

- Job creation and enqueueing.
- Job claiming.
- Successful completion.
- Execution failure handling.
- Ownership validation.
- Delayed job promotion.
- Abandoned job recovery.

This avoids exposing intermediate queue states to
concurrently operating services during successful script
execution.

Redis script atomicity provides isolation from concurrent
Redis commands. It does not provide automatic rollback
of prior writes when a script encounters a runtime error.

## 10. Delivery Semantics

The system is designed for at-least-once task execution.

A worker may execute a task successfully but crash before
acknowledging the result.

In that situation, recovery can cause another worker to
execute the same task.

Therefore:

- Exactly-once execution is not guaranteed.
- Tasks with external side effects should be idempotent.
- Claim tokens protect job state, not arbitrary external
  side effects.
- Retry exhaustion can terminate unsuccessfully executed
  jobs.

## 11. Scalability Model

Worker services can be replicated independently.

```mermaid
flowchart LR
    API[API Service] --> Redis[(Redis)]

    Redis <--> W1[Worker 1]
    Redis <--> W2[Worker 2]
    Redis <--> W3[Worker 3]
    Redis <--> W4[Worker 4]
    Redis <--> WN[Worker N]
```

The measured four-worker configuration achieved
98.37% scaling efficiency.

The eight-worker configuration achieved 75.04%
scaling efficiency under the tested workload.

Shared infrastructure, client concurrency and resource
contention may influence scaling efficiency.

See [Benchmark Results](benchmarks/README.md).

## 12. Failure Model

| Failure | System Behavior |
|---|---|
| Task execution error | Retry according to policy |
| Retry attempts exhausted | Move job to DLQ |
| Worker process crash | Detect heartbeat expiration and recover job |
| Stale worker acknowledgement | Reject invalid execution ownership |
| Redis unavailable | Redis-dependent operations cannot proceed |
| Redis restored | Services can resume through connection recovery or restart |
| API process restart | Previously persisted job state remains in Redis |

A single Redis instance remains a shared dependency
and a single point of failure.

## 13. Security Boundaries

The hardened deployment separates the application services
from direct external Redis access.

Redis operations are governed by ACL permissions and
application-specific key restrictions.

Administrative dead-letter queue operations require a
separate application administration token.

Container restrictions reduce privileges and limit
filesystem modification and resource consumption.

The hardened configuration does not implement a complete
multi-tenant authorization system.

## 14. Architectural Limitations

The current system does not provide:

- Exactly-once execution.
- Multi-region deployment.
- Redis replication and automatic failover.
- Distributed transactional execution of external side effects.
- General-purpose API user authentication.
- Automatic worker scaling based on workload.

These are potential areas for future development.