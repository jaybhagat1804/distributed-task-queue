from uuid import UUID

from redis import Redis

from common.constants import (
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)


# --------------------------------------------------
# Worker Registry Exceptions
# --------------------------------------------------

class WorkerRegistryError(Exception):

    pass

class WorkerLeaseLostError(WorkerRegistryError):
    """Raised when a worker no longer owns a valid heartbeat."""

class WorkerAlreadyRegisteredError(WorkerRegistryError):

    pass


class WorkerRegistryDataError(WorkerRegistryError):

    pass


# --------------------------------------------------
# Lua Script: Register Worker
# --------------------------------------------------

_REGISTER_WORKER_SCRIPT = """
local registered_key = KEYS[1]
local heartbeat_key = KEYS[2]

local worker_id = ARGV[1]
local ttl = tonumber(ARGV[2])

local registered_type = redis.call(
    'TYPE', registered_key
).ok

local heartbeat_type = redis.call(
    'TYPE', heartbeat_key
).ok

if registered_type ~= 'none'
    and registered_type ~= 'set' then

    return redis.error_reply(
        'Invalid registered workers key type'
    )
end

if heartbeat_type ~= 'none'
    and heartbeat_type ~= 'string' then

    return redis.error_reply(
        'Invalid worker heartbeat key type'
    )
end

if redis.call(
    'SISMEMBER',
    registered_key,
    worker_id
) == 1 then

    return 0
end

if redis.call(
    'EXISTS',
    heartbeat_key
) == 1 then

    return 0
end

redis.call(
    'SET',
    heartbeat_key,
    worker_id,
    'EX',
    ttl
)

redis.call(
    'SADD',
    registered_key,
    worker_id
)

return 1
"""


# --------------------------------------------------
# Lua Script: Refresh Worker Heartbeat
# --------------------------------------------------

_REFRESH_HEARTBEAT_SCRIPT = """
local registered_key = KEYS[1]
local heartbeat_key = KEYS[2]

local worker_id = ARGV[1]
local ttl = tonumber(ARGV[2])

if redis.call(
    'SISMEMBER',
    registered_key,
    worker_id
) == 0 then

    return 0
end

local heartbeat_value = redis.call(
    'GET',
    heartbeat_key
)

if not heartbeat_value then

    return 0
end

if heartbeat_value ~= worker_id then

    return redis.error_reply(
        'Invalid worker heartbeat value'
    )
end

return redis.call(
    'EXPIRE',
    heartbeat_key,
    ttl
)
"""


# --------------------------------------------------
# Lua Script: Unregister Worker
# --------------------------------------------------

_UNREGISTER_WORKER_SCRIPT = """
local registered_key = KEYS[1]
local heartbeat_key = KEYS[2]

local worker_id = ARGV[1]

if redis.call(
    'SISMEMBER',
    registered_key,
    worker_id
) == 0 then

    return 0
end

local heartbeat_value = redis.call(
    'GET',
    heartbeat_key
)

if not heartbeat_value then

    return 0
end

if heartbeat_value ~= worker_id then

    return redis.error_reply(
        'Invalid worker heartbeat value'
    )
end

redis.call(
    'DEL',
    heartbeat_key
)

redis.call(
    'SREM',
    registered_key,
    worker_id
)

return 1
"""


# --------------------------------------------------
# Worker Registry
# --------------------------------------------------

class WorkerRegistry:

    def __init__(
        self,
        client: Redis,
        ttl_seconds: int,
    ) -> None:

        if (
            type(ttl_seconds) is not int
            or ttl_seconds <= 0
        ):

            raise ValueError(
                "Heartbeat TTL must be a positive integer."
            )

        self._client = client

        self._ttl_seconds = ttl_seconds

        self._register_script = client.register_script(
            _REGISTER_WORKER_SCRIPT
        )

        self._refresh_script = client.register_script(
            _REFRESH_HEARTBEAT_SCRIPT
        )

        self._unregister_script = client.register_script(
            _UNREGISTER_WORKER_SCRIPT
        )


    # --------------------------------------------------
    # Register Worker
    # --------------------------------------------------

    def register(
        self,
        worker_id: UUID | str,
    ) -> None:

        normalized_id = str(
            UUID(str(worker_id))
        )

        result = self._register_script(
            keys=[
                REGISTERED_WORKERS_KEY,
                worker_heartbeat_key(normalized_id),
            ],
            args=[
                normalized_id,
                self._ttl_seconds,
            ],
        )

        if result != 1:

            raise WorkerAlreadyRegisteredError(
                f"Worker {normalized_id} is already registered."
            )


    # --------------------------------------------------
    # Refresh Worker Heartbeat
    # --------------------------------------------------

    def refresh_heartbeat(
        self,
        worker_id: UUID | str,
    ) -> bool:

        normalized_id = str(
            UUID(str(worker_id))
        )

        result = self._refresh_script(
            keys=[
                REGISTERED_WORKERS_KEY,
                worker_heartbeat_key(normalized_id),
            ],
            args=[
                normalized_id,
                self._ttl_seconds,
            ],
        )

        return result == 1


    # --------------------------------------------------
    # Check Worker Liveness
    # --------------------------------------------------

    def is_alive(
        self,
        worker_id: UUID | str,
    ) -> bool:

        normalized_id = str(
            UUID(str(worker_id))
        )

        heartbeat_value = self._client.get(
            worker_heartbeat_key(normalized_id)
        )

        if heartbeat_value is None:

            return False

        if heartbeat_value != normalized_id:

            raise WorkerRegistryDataError(
                f"Invalid heartbeat value for worker {normalized_id}."
            )

        return True

    def is_registered_and_dead(
        self,
        worker_id: UUID | str,
    ) -> bool:

        worker_id_str = str(UUID(str(worker_id)))

        with self._client.pipeline(
            transaction=True
        ) as pipeline:

            pipeline.sismember(
                REGISTERED_WORKERS_KEY,
                worker_id_str,
            )

            pipeline.get(
                worker_heartbeat_key(worker_id_str)
            )

            registered, heartbeat = pipeline.execute()

        if not registered:
            return False

        if heartbeat is None:
            return True

        if heartbeat != worker_id_str:
            raise WorkerRegistryDataError(
                f"Invalid heartbeat value for worker "
                f"{worker_id_str}."
            )

        return False


    # --------------------------------------------------
    # Get Heartbeat TTL
    # --------------------------------------------------

    def get_heartbeat_ttl(
        self,
        worker_id: UUID | str,
    ) -> int:

        normalized_id = str(
            UUID(str(worker_id))
        )

        return self._client.ttl(
            worker_heartbeat_key(normalized_id)
        )


    # --------------------------------------------------
    # List Registered Workers
    # --------------------------------------------------

    def list_registered_workers(self) -> list[UUID]:

        worker_ids = set()

        for worker_id in self._client.sscan_iter(
            REGISTERED_WORKERS_KEY
        ):

            try:

                normalized_id = UUID(worker_id)

                if str(normalized_id) != worker_id:

                    raise ValueError(
                        "Non-canonical worker UUID."
                    )

                worker_ids.add(normalized_id)

            except (ValueError, TypeError) as exc:

                raise WorkerRegistryDataError(
                    "Invalid worker ID in registered workers set."
                ) from exc

        return sorted(worker_ids)


    # --------------------------------------------------
    # Unregister Worker
    # --------------------------------------------------

    def unregister(
        self,
        worker_id: UUID | str,
    ) -> bool:

        normalized_id = str(
            UUID(str(worker_id))
        )

        result = self._unregister_script(
            keys=[
                REGISTERED_WORKERS_KEY,
                worker_heartbeat_key(normalized_id),
            ],
            args=[
                normalized_id,
            ],
        )

        return result == 1