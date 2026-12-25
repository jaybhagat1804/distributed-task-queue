from common.worker_registry import (
    WorkerRegistry,
    WorkerLeaseLostError,
)

from worker.heartbeat import HeartbeatManager

import logging
import time
from uuid import uuid4

from common.config import Settings
from common.constants import JobStatus
from common.models import Job
from common.queue import (
    TaskQueue,
    ClaimContentionError,
    QueueDataError,
)

from worker.registry import (
    TaskRegistry,
    TaskError,
)


logger = logging.getLogger(__name__)


class Worker:

    def __init__(
        self,
        queue: TaskQueue,
        registry: TaskRegistry,
        settings: Settings,
        worker_registry: WorkerRegistry | None = None,
    ) -> None:
        self.worker_id = uuid4()

        self.queue = queue
        self.registry = registry
        self.settings = settings

        self.worker_registry = worker_registry

        self._stop_requested = False

        self.heartbeat: HeartbeatManager | None = None

        if self.worker_registry is not None:
            self.heartbeat = HeartbeatManager(
                registry=self.worker_registry,
                worker_id=self.worker_id,
                interval_seconds=(
                    settings.heartbeat_interval_seconds
                ),
            )


    @property
    def stop_requested(self) -> bool:

        return self._stop_requested


    def request_stop(self) -> None:

        self._stop_requested = True

    def _ensure_lease(self) -> None:
        if (
            self.heartbeat is not None
            and self.heartbeat.lease_lost
        ):
            raise WorkerLeaseLostError(
                f"Worker {self.worker_id} lost its heartbeat lease."
            )


    # --------------------------------------------------
    # Execute a Claimed Job
    # --------------------------------------------------

    def _execute_job(self, job: Job) -> None:
        if (
            job.status != JobStatus.RUNNING
            or job.worker_id != self.worker_id
            or job.claim_token is None
        ):
            raise QueueDataError(
                "Worker received a job without valid ownership."
            )

        self._ensure_lease()

        logger.info(
            "Worker %s executing job %s | type=%s | attempt=%s/%s",
            self.worker_id,
            job.id,
            job.type,
            job.attempts,
            job.max_attempts,
        )

        try:
            result = self.registry.execute(
                job.type,
                job.data,
            )

        except TaskError as exc:
            error_message = (
                str(exc).strip() or "Task execution failed."
            )

            logger.warning(
                "Job %s execution failed: %s",
                job.id,
                error_message,
            )

            self._ensure_lease()

            updated_job = self.queue.fail_job(
                job_id=job.id,
                worker_id=self.worker_id,
                claim_token=job.claim_token,
                error=error_message,
            )

            if updated_job.status == JobStatus.PENDING:
                logger.info(
                    "Job %s returned to pending queue. "
                    "Attempts used: %s/%s.",
                    job.id,
                    updated_job.attempts,
                    updated_job.max_attempts,
                )

            elif updated_job.status == JobStatus.FAILED:
                logger.error(
                    "Job %s permanently failed after %s attempts.",
                    job.id,
                    updated_job.attempts,
                )

            return

        self._ensure_lease()

        self.queue.complete_job(
            job_id=job.id,
            worker_id=self.worker_id,
            claim_token=job.claim_token,
            result=result,
        )

        logger.info(
            "Job %s completed successfully by worker %s.",
            job.id,
            self.worker_id,
        )


    # --------------------------------------------------
    # Process a Single Job
    # --------------------------------------------------

    def run_once(self) -> bool:

        if self.stop_requested:
            return False

        self._ensure_lease()

        try:
            job = self.queue.claim_job(
                self.worker_id
            )

        except ClaimContentionError:
            logger.debug(
                "Worker %s encountered claim contention.",
                self.worker_id,
            )

            return False

        if job is None:
            return False

        self._execute_job(job)

        return True


    # --------------------------------------------------
    # Main Worker Execution Loop
    # --------------------------------------------------

    def run(self) -> None:
        logger.info(
            "Worker %s started.",
            self.worker_id,
        )

        logger.info(
            "Supported task types: %s",
            ", ".join(self.registry.supported_types()),
        )

        logger.info(
            "Worker polling interval: %s seconds.",
            self.settings.worker_poll_interval_seconds,
        )

        try:
            if self.worker_registry is not None:
                self.worker_registry.register(
                    self.worker_id
                )

                logger.info(
                    "Worker %s registered successfully.",
                    self.worker_id,
                )

            if self.heartbeat is not None:
                self.heartbeat.start()

            logger.info(
                "Worker ready to process jobs."
            )

            while not self.stop_requested:
                self._ensure_lease()

                job_processed = self.run_once()

                if (
                    not job_processed
                    and not self.stop_requested
                ):
                    time.sleep(
                        self.settings.worker_poll_interval_seconds
                    )

        finally:
            if self.heartbeat is not None:
                self.heartbeat.stop()

            logger.info(
                "Worker %s stopped.",
                self.worker_id,
            )

        self._ensure_lease()

        if self.worker_registry is not None:
            unregistered = self.worker_registry.unregister(
                self.worker_id
            )

            if not unregistered:
                raise WorkerLeaseLostError(
                    f"Worker {self.worker_id} could not "
                    "be deregistered with a valid lease."
                )

            logger.info(
                "Worker %s deregistered successfully.",
                self.worker_id,
            )