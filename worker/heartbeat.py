import logging
import threading
from uuid import UUID

from common.worker_registry import WorkerRegistry


logger = logging.getLogger(__name__)


class HeartbeatManager:
    def __init__(
        self,
        registry: WorkerRegistry,
        worker_id: UUID,
        interval_seconds: int,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError(
                "Heartbeat interval must be positive."
            )

        self.registry = registry
        self.worker_id = worker_id
        self.interval_seconds = interval_seconds

        self._stop_event = threading.Event()
        self._lease_lost_event = threading.Event()

        self._thread: threading.Thread | None = None

    @property
    def lease_lost(self) -> bool:
        return self._lease_lost_event.is_set()

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError(
                "Heartbeat manager has already been started."
            )

        self._thread = threading.Thread(
            target=self._run,
            name=f"heartbeat-{self.worker_id}",
            daemon=False,
        )

        self._thread.start()

        logger.info(
            "Heartbeat thread started for worker %s.",
            self.worker_id,
        )

    def _run(self) -> None:
        while not self._stop_event.wait(
            self.interval_seconds
        ):
            try:
                refreshed = self.registry.refresh_heartbeat(
                    self.worker_id
                )

                if not refreshed:
                    self._lease_lost_event.set()

                    logger.error(
                        "Heartbeat lease lost for worker %s.",
                        self.worker_id,
                    )

                    return

                logger.debug(
                    "Heartbeat refreshed for worker %s.",
                    self.worker_id,
                )

            except Exception:
                self._lease_lost_event.set()

                logger.exception(
                    "Heartbeat refresh failed for worker %s.",
                    self.worker_id,
                )

                return

    def stop(self) -> None:
        self._stop_event.set()

        if (
            self._thread is not None
            and self._thread.ident is not None
        ):
            self._thread.join()

        logger.info(
            "Heartbeat thread stopped for worker %s.",
            self.worker_id,
        )