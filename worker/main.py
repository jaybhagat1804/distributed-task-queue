import logging
import signal

from common.config import get_settings
from common.queue import TaskQueue
from common.redis_client import create_redis_client

from worker.tasks import build_task_registry
from worker.worker import Worker

from common.worker_registry import WorkerRegistry
from common.retry_policy import RetryPolicy

from common.delayed_queue import DelayedRetryQueue

logger = logging.getLogger(__name__)


def main() -> int:

    # Configure worker logging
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

        # Load application configuration
        settings = get_settings()

        # Initialize Redis client
        redis_client = create_redis_client(settings)

        try:

            # Initialize task queue
            retry_policy = RetryPolicy.from_settings(
                settings
            )

            delayed_queue = DelayedRetryQueue(
                client=redis_client,
                retry_policy=retry_policy,
            )

            queue = TaskQueue(
                redis_client,
                delayed_queue=delayed_queue,
            )

            registry = build_task_registry()

            worker_registry = WorkerRegistry(
                client=redis_client,
                ttl_seconds=settings.heartbeat_ttl_seconds,
            )

            worker = Worker(
                queue=queue,
                registry=registry,
                settings=settings,
                worker_registry=worker_registry,
            )

            # Signal handler
            def handle_shutdown(signum, frame):

                worker.request_stop()

            # Register signal handlers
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

            # Verify Redis connectivity
            redis_client.ping()

            logger.info(
                "Redis connection established successfully."
            )

            logger.info(
                "Worker initialized with ID: %s",
                worker.worker_id,
            )

            # Start worker
            worker.run()

        finally:

            # Release Redis resources
            redis_client.close()

            logger.info(
                "Redis connection closed."
            )

    except KeyboardInterrupt:

        logger.info(
            "Worker interrupted during initialization."
        )

        return 0

    except Exception:

        logger.exception(
            "Worker terminated due to an unexpected error."
        )

        return 1

    finally:

        # Restore previous signal handlers
        for signum, previous_handler in (
            previous_signal_handlers.items()
        ):

            signal.signal(
                signum,
                previous_handler,
            )

    logger.info(
        "Worker process exited gracefully."
    )

    return 0


if __name__ == "__main__":

    raise SystemExit(main())