import logging
import time

from uuid import UUID

from common.delayed_queue import DelayedRetryQueue


logger = logging.getLogger(__name__)


class Scheduler:

    def __init__(
        self,
        delayed_queue: DelayedRetryQueue,
        interval_seconds: float,
        batch_size: int,
    ) -> None:

        if not 0 < interval_seconds <= 60:

            raise ValueError(
                "Scheduler interval must be "
                "between 0 and 60 seconds."
            )

        if (
            type(batch_size) is not int
            or not 1 <= batch_size <= 1000
        ):

            raise ValueError(
                "Scheduler batch size must be "
                "between 1 and 1000."
            )

        self.delayed_queue = delayed_queue

        self.interval_seconds = interval_seconds

        self.batch_size = batch_size

        self._stop_requested = False

    @property
    def stop_requested(self) -> bool:

        return self._stop_requested

    def request_stop(self) -> None:

        self._stop_requested = True

    def run_once(self) -> list[UUID]:

        due_job_ids = (
            self.delayed_queue.list_due_job_ids(
                limit=self.batch_size,
            )
        )

        promoted_jobs = []

        for job_id in due_job_ids:

            promoted = (
                self.delayed_queue.promote_due_job(
                    job_id
                )
            )

            if promoted:

                promoted_jobs.append(job_id)

                logger.debug(
                    "Delayed job %s promoted.",
                    job_id,
                )

        if promoted_jobs:

            logger.info(
                "Promoted %s delayed jobs "
                "to the pending queue.",
                len(promoted_jobs),
            )

        return promoted_jobs

    def run(self) -> None:

        logger.info(
            "Scheduler service started."
        )

        logger.info(
            "Scheduler interval: %s seconds.",
            self.interval_seconds,
        )

        logger.info(
            "Scheduler batch size: %s.",
            self.batch_size,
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
                "Scheduler service stopped."
            )