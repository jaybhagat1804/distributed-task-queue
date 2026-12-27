from datetime import datetime
from typing import TypedDict

from redis import Redis

from common.constants import (
    PENDING_QUEUE_KEY,
    PROCESSING_QUEUE_KEY,
    DELAYED_QUEUE_KEY,
    DEAD_LETTER_QUEUE_KEY,
    REDRIVEN_JOBS_KEY,
)
from common.models import utc_now
from common.queue import TaskQueue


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