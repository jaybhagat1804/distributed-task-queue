from datetime import datetime
from typing import Literal, TypedDict
from uuid import UUID

from redis import Redis

from common.constants import (
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
    DEAD_LETTER_QUEUE_KEY,
    REDRIVEN_JOBS_KEY,
    REGISTERED_WORKERS_KEY,
    JobStatus,
    job_key,
    worker_heartbeat_key,
)
from common.models import utc_now
from common.queue import TaskQueue, QueueDataError
from common.worker_registry import WorkerRegistry


_MONITORING_BATCH_SIZE = 100


class QueueDepthSnapshot(TypedDict):

    ready: int
    processing: int
    delayed: int
    dead_letter: int


class MonitoringSnapshot(TypedDict):

    job_counts: dict[str, int]
    queue_depths: QueueDepthSnapshot
    redriven_jobs: int
    captured_at: datetime


class WorkerSnapshot(TypedDict):

    worker_id: UUID
    status: Literal["ALIVE", "EXPIRED"]
    heartbeat_ttl_ms: int | None
    running_job_ids: list[UUID]


class WorkerCountsSnapshot(TypedDict):

    registered: int
    active: int
    expired: int
    busy: int
    idle: int
    assigned_jobs: int


class WorkerMonitoringSnapshot(TypedDict):

    worker_counts: WorkerCountsSnapshot
    workers: list[WorkerSnapshot]
    captured_at: datetime


class QueueMonitor:

    def __init__(
        self,
        client: Redis,
        queue: TaskQueue,
    ):

        self._client = client
        self._queue = queue

    def get_snapshot(self) -> MonitoringSnapshot:

        """Collect job statistics and current queue depths."""

        job_counts = self._queue.get_stats()

        with self._client.pipeline(
            transaction=True
        ) as pipeline:

            pipeline.llen(
                PENDING_QUEUE_KEY
            )

            pipeline.llen(
                PROCESSING_QUEUE_KEY
            )

            pipeline.zcard(
                DELAYED_QUEUE_KEY
            )

            pipeline.scard(
                DEAD_LETTER_QUEUE_KEY
            )

            pipeline.hlen(
                REDRIVEN_JOBS_KEY
            )

            (
                ready_count,
                processing_count,
                delayed_count,
                dead_letter_count,
                redriven_count,
            ) = pipeline.execute()

        return {
            "job_counts": job_counts,
            "queue_depths": {
                "ready": ready_count,
                "processing": processing_count,
                "delayed": delayed_count,
                "dead_letter": dead_letter_count,
            },
            "redriven_jobs": redriven_count,
            "captured_at": utc_now(),
        }


class WorkerMonitor:

    def __init__(
        self,
        client: Redis,
        worker_registry: WorkerRegistry,
    ):

        self._client = client

        self._worker_registry = worker_registry

    def _get_running_job_assignments(
        self,
    ) -> dict[UUID, list[UUID]]:

        """Collect running job IDs grouped by worker ID."""

        raw_job_ids = self._client.lrange(
            PROCESSING_QUEUE_KEY,
            0,
            -1,
        )

        try:

            job_ids = list(
                dict.fromkeys(
                    UUID(str(raw_job_id))
                    for raw_job_id in raw_job_ids
                )
            )

        except ValueError as exc:

            raise QueueDataError(
                "Invalid job ID in processing queue."
            ) from exc

        assignments: dict[
            UUID,
            list[UUID],
        ] = {}

        for start in range(
            0,
            len(job_ids),
            _MONITORING_BATCH_SIZE,
        ):

            batch = job_ids[
                start:start + _MONITORING_BATCH_SIZE
            ]

            with self._client.pipeline(
                transaction=False
            ) as pipeline:

                for job_id in batch:

                    pipeline.hmget(
                        job_key(job_id),
                        [
                            "status",
                            "worker_id",
                        ],
                    )

                records = pipeline.execute()

            for job_id, record in zip(
                batch,
                records,
                strict=True,
            ):

                status, raw_worker_id = record

                # A job may have completed or been recovered
                # after the processing queue was read.

                if status != JobStatus.RUNNING:

                    continue

                if not raw_worker_id:

                    raise QueueDataError(
                        f"Running job {job_id} "
                        "has no assigned worker."
                    )

                try:

                    worker_id = UUID(
                        str(raw_worker_id)
                    )

                except ValueError as exc:

                    raise QueueDataError(
                        f"Running job {job_id} "
                        "has an invalid worker ID."
                    ) from exc

                assignments.setdefault(
                    worker_id,
                    [],
                ).append(job_id)

        return assignments

    def _get_worker_snapshots(
        self,
        assignments: dict[UUID, list[UUID]],
    ) -> list[WorkerSnapshot]:

        """Collect registered workers and their lease state."""

        worker_ids = sorted(
            {
                UUID(str(worker_id))
                for worker_id in (
                    self._worker_registry
                    .list_registered_workers()
                )
            },
            key=str,
        )

        workers: list[WorkerSnapshot] = []

        for start in range(
            0,
            len(worker_ids),
            _MONITORING_BATCH_SIZE,
        ):

            batch = worker_ids[
                start:start + _MONITORING_BATCH_SIZE
            ]

            with self._client.pipeline(
                transaction=True
            ) as pipeline:

                for worker_id in batch:

                    heartbeat_key = (
                        worker_heartbeat_key(worker_id)
                    )

                    pipeline.sismember(
                        REGISTERED_WORKERS_KEY,
                        str(worker_id),
                    )

                    pipeline.get(
                        heartbeat_key
                    )

                    pipeline.pttl(
                        heartbeat_key
                    )

                records = pipeline.execute()

            for index, worker_id in enumerate(batch):

                offset = index * 3

                (
                    registered,
                    heartbeat_value,
                    ttl_ms,
                ) = records[offset:offset + 3]

                # The worker may have unregistered or
                # been removed by the reaper.

                if not registered:

                    continue

                running_job_ids = sorted(
                    assignments.get(
                        worker_id,
                        [],
                    ),
                    key=str,
                )

                if (
                    heartbeat_value is None
                    or ttl_ms == -2
                ):

                    workers.append(
                        {
                            "worker_id": worker_id,
                            "status": "EXPIRED",
                            "heartbeat_ttl_ms": None,
                            "running_job_ids": (
                                running_job_ids
                            ),
                        }
                    )

                    continue

                if heartbeat_value != str(worker_id):

                    raise QueueDataError(
                        f"Invalid heartbeat value "
                        f"for worker {worker_id}."
                    )

                if ttl_ms < 0:

                    raise QueueDataError(
                        f"Worker {worker_id} "
                        "has an invalid heartbeat TTL."
                    )

                workers.append(
                    {
                        "worker_id": worker_id,
                        "status": "ALIVE",
                        "heartbeat_ttl_ms": ttl_ms,
                        "running_job_ids": (
                            running_job_ids
                        ),
                    }
                )

        return workers

    def get_snapshot(
        self,
    ) -> WorkerMonitoringSnapshot:

        """Collect worker availability and assigned jobs."""

        assignments = (
            self._get_running_job_assignments()
        )

        workers = self._get_worker_snapshots(
            assignments
        )

        active_workers = [
            worker
            for worker in workers
            if worker["status"] == "ALIVE"
        ]

        busy_count = sum(
            1
            for worker in active_workers
            if worker["running_job_ids"]
        )

        idle_count = sum(
            1
            for worker in active_workers
            if not worker["running_job_ids"]
        )

        assigned_jobs_count = sum(
            len(worker["running_job_ids"])
            for worker in workers
        )

        registered_count = len(workers)

        active_count = len(active_workers)

        return {
            "worker_counts": {
                "registered": registered_count,
                "active": active_count,
                "expired": (
                    registered_count - active_count
                ),
                "busy": busy_count,
                "idle": idle_count,
                "assigned_jobs": assigned_jobs_count,
            },
            "workers": workers,
            "captured_at": utc_now(),
        }