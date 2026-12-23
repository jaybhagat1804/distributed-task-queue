import logging
import time
from uuid import uuid4

from common.config import Settings
from common.queue import TaskQueue

from worker.registry import TaskRegistry


logger = logging.getLogger(__name__)


class Worker:

    def __init__(
        self,
        queue: TaskQueue,
        registry: TaskRegistry,
        settings: Settings,
    ) -> None:

        self.worker_id = uuid4()

        self.queue = queue

        self.registry = registry

        self.settings = settings

        self._stop_requested = False


    @property
    def stop_requested(self) -> bool:

        return self._stop_requested


    def request_stop(self) -> None:

        self._stop_requested = True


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

        logger.info(
            "Worker is idle. Task execution is not enabled yet."
        )

        try:

            while not self.stop_requested:

                # Temporary idle loop.
                # Actual job execution will be implemented in Phase 3.3.

                time.sleep(
                    self.settings.worker_poll_interval_seconds
                )

        finally:

            logger.info(
                "Worker %s stopped.",
                self.worker_id,
            )