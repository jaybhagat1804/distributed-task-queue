
from redis import Redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from common.config import Settings, get_settings


def create_redis_client(
    settings: Settings | None = None,
) -> Redis:

    """Create a Redis client with a bounded connection pool.

    The caller owns the client and is responsible
    for closing it during application shutdown.
    """

    if settings is None:
        settings = get_settings()

    if settings.redis_url.query is not None:
        raise ValueError(
            "Configure Redis connection options through "
            "application settings, not URL query parameters."
        )

    client = Redis.from_url(
        str(settings.redis_url),
        decode_responses=True,
        max_connections=settings.redis_max_connections,
        socket_connect_timeout=(
            settings.redis_connect_timeout_seconds
        ),
        socket_timeout=(
            settings.redis_socket_timeout_seconds
        ),
        health_check_interval=(
            settings.redis_health_check_interval_seconds
        ),
        retry=Retry(NoBackoff(), 0),
    )

    return client
