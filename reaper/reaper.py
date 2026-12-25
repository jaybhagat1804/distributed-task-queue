import logging
import time

from uuid import UUID

from common.worker_registry import WorkerRegistry
from common.recovery import JobRecovery

logger = logging.getLogger(__name__)

class Reaper:

    def __init__(
        self,
        worker_registry: WorkerRegistry,
        interval_seconds: int,
        recovery: JobRecovery | None = None,
    ) -> None:

        if interval_seconds <= 0:

            raise ValueError(
                "Reaper interval must be positive."
            )

        self.worker_registry = worker_registry

        self.interval_seconds = interval_seconds

        self.recovery = recovery

        self._stop_requested = False

        self._known_dead_workers: set[UUID] = set()

    @property
    def stop_requested(self) -> bool:

        return self._stop_requested

    def request_stop(self) -> None:

        self._stop_requested = True

    def run_once(self) -> list[UUID]:

        registered_workers = (
            self.worker_registry.list_registered_workers()
        )

        dead_workers: set[UUID] = set()

        for worker_id in registered_workers:

            if self.worker_registry.is_registered_and_dead(
                worker_id
            ):

                dead_workers.add(worker_id)

        newly_dead_workers = (
            dead_workers - self._known_dead_workers
        )

        for worker_id in sorted(newly_dead_workers):

            logger.warning(
                "Dead worker detected: %s",
                worker_id,
            )

        self._known_dead_workers = dead_workers

        # NEW: Recover jobs belonging to expired workers.

        if self.recovery is not None:

            for worker_id in sorted(dead_workers):

                recovery_result = (
                    self.recovery.recover_worker(
                        worker_id
                    )
                )

                logger.info(
                    "Recovery completed for worker %s | "
                    "Requeued: %s | "
                    "Failed: %s | "
                    "Registration removed: %s",
                    worker_id,
                    recovery_result.requeued,
                    recovery_result.failed,
                    recovery_result.registration_removed,
                )

        logger.debug(
            "Reaper scan completed. "
            "Registered workers: %s | "
            "Dead workers: %s",
            len(registered_workers),
            len(dead_workers),
        )

        return sorted(dead_workers)

    def run(self) -> None:

        logger.info("Reaper service started.")

        logger.info(
            "Reaper scanning interval: %s seconds.",
            self.interval_seconds,
        )

        try:

            while not self.stop_requested:

                self.run_once()

                if not self.stop_requested:

                    time.sleep(
                        self.interval_seconds
                    )

        finally:

            logger.info(
                "Reaper service stopped."
            )