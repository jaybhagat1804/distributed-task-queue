import logging
import signal

from common.config import get_settings
from common.redis_client import create_redis_client
from common.worker_registry import WorkerRegistry

from reaper.reaper import Reaper
from common.recovery import JobRecovery

from common.retry_policy import RetryPolicy

from common.delayed_queue import DelayedRetryQueue

logger = logging.getLogger(__name__)

def main() -> int:

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | "
            "%(process)d | "
            "%(name)s | "
            "%(message)s"
        ),
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    previous_signal_handlers = {}

    try:

        settings = get_settings()

        redis_client = create_redis_client(
            settings
        )

        try:

            worker_registry = WorkerRegistry(
            client=redis_client,
            ttl_seconds=(
                settings.heartbeat_ttl_seconds
            ),
        )

            # NEW: Initialize job recovery service.

            retry_policy = RetryPolicy.from_settings(
                settings
            )

            delayed_queue = DelayedRetryQueue(
                client=redis_client,
                retry_policy=retry_policy,
            )

            recovery = JobRecovery(
                client=redis_client,
                worker_registry=worker_registry,
                delayed_queue=delayed_queue,
            )

            reaper = Reaper(
                worker_registry=worker_registry,
                interval_seconds=(
                    settings.reaper_interval_seconds
                ),
                recovery=recovery,
            )

            def handle_shutdown(signum, frame):

                reaper.request_stop()

            for signum in (
                signal.SIGINT,
                signal.SIGTERM,
            ):

                previous_signal_handlers[signum] = (
                    signal.signal(
                        signum,
                        handle_shutdown,
                    )
                )

            redis_client.ping()

            logger.info(
                "Redis connection established successfully."
            )

            reaper.run()

        finally:

            redis_client.close()

            logger.info(
                "Redis connection closed."
            )

    except KeyboardInterrupt:

        logger.info(
            "Reaper interrupted."
        )

        return 0

    except Exception:

        logger.exception(
            "Reaper terminated due to an unexpected error."
        )

        return 1

    finally:

        for signum, previous_handler in (
            previous_signal_handlers.items()
        ):

            signal.signal(
                signum,
                previous_handler,
            )

    logger.info(
        "Reaper process exited gracefully."
    )

    return 0

if __name__ == "__main__":

    raise SystemExit(main())