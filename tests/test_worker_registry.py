import time
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError

from common.constants import (
    REGISTERED_WORKERS_KEY,
    worker_heartbeat_key,
)

from common.worker_registry import (
    WorkerRegistry,
    WorkerAlreadyRegisteredError,
    WorkerRegistryDataError,
)


# --------------------------------------------------
# Worker Registry Fixture
# --------------------------------------------------

@pytest.fixture
def registry(redis_db):

    return WorkerRegistry(
        redis_db,
        ttl_seconds=10,
    )


# --------------------------------------------------
# Test 1: Successful Worker Registration
# --------------------------------------------------

def test_worker_registration(registry, redis_db):

    worker_id = uuid4()

    registry.register(worker_id)

    assert redis_db.sismember(
        REGISTERED_WORKERS_KEY,
        str(worker_id),
    )

    assert redis_db.get(
        worker_heartbeat_key(worker_id)
    ) == str(worker_id)

    assert registry.is_alive(worker_id)

    ttl = registry.get_heartbeat_ttl(worker_id)

    assert 0 < ttl <= 10


# --------------------------------------------------
# Test 2: Duplicate Worker Registration
# --------------------------------------------------

def test_duplicate_worker_registration(
    registry,
    redis_db,
):

    worker_id = uuid4()

    registry.register(worker_id)

    # Reduce TTL to verify duplicate registration
    # does not renew the heartbeat.
    redis_db.pexpire(
        worker_heartbeat_key(worker_id),
        5000,
    )

    with pytest.raises(
        WorkerAlreadyRegisteredError
    ):

        registry.register(worker_id)

    assert 0 < redis_db.pttl(
        worker_heartbeat_key(worker_id)
    ) <= 5000


# --------------------------------------------------
# Test 3: Heartbeat Refresh
# --------------------------------------------------

def test_heartbeat_refresh(registry, redis_db):

    worker_id = uuid4()

    registry.register(worker_id)

    heartbeat_key = worker_heartbeat_key(
        worker_id
    )

    redis_db.pexpire(
        heartbeat_key,
        2000,
    )

    ttl_before = redis_db.pttl(
        heartbeat_key
    )

    assert registry.refresh_heartbeat(worker_id)

    ttl_after = redis_db.pttl(
        heartbeat_key
    )

    assert ttl_after > ttl_before

    assert 8000 < ttl_after <= 10000


# --------------------------------------------------
# Test 4: Unknown Worker
# --------------------------------------------------

def test_unknown_worker(registry):

    worker_id = uuid4()

    assert not registry.is_alive(worker_id)

    assert not registry.refresh_heartbeat(worker_id)

    assert not registry.unregister(worker_id)

    assert registry.get_heartbeat_ttl(
        worker_id
    ) == -2

    assert worker_id not in (
        registry.list_registered_workers()
    )


# --------------------------------------------------
# Test 5: Heartbeat Expiration
# --------------------------------------------------

def test_heartbeat_expiration(redis_db):

    registry = WorkerRegistry(
        redis_db,
        ttl_seconds=1,
    )

    worker_id = uuid4()

    registry.register(worker_id)

    assert registry.is_alive(worker_id)

    deadline = time.monotonic() + 5

    while (
        registry.is_alive(worker_id)
        and time.monotonic() < deadline
    ):

        time.sleep(0.05)

    assert not registry.is_alive(worker_id)

    assert registry.get_heartbeat_ttl(
        worker_id
    ) == -2

    assert worker_id in (
        registry.list_registered_workers()
    )


# --------------------------------------------------
# Test 6: Expired Heartbeat Cannot Be Recreated
# --------------------------------------------------

def test_expired_heartbeat_not_recreated(
    registry,
    redis_db,
):

    worker_id = uuid4()

    registry.register(worker_id)

    # Simulate the heartbeat key being absent
    # after expiration.
    redis_db.delete(
        worker_heartbeat_key(worker_id)
    )

    assert not registry.refresh_heartbeat(worker_id)

    assert not registry.is_alive(worker_id)

    assert not registry.unregister(worker_id)

    assert worker_id in (
        registry.list_registered_workers()
    )

    with pytest.raises(
        WorkerAlreadyRegisteredError
    ):

        registry.register(worker_id)

    assert not redis_db.exists(
        worker_heartbeat_key(worker_id)
    )


# --------------------------------------------------
# Test 7: Graceful Worker Deregistration
# --------------------------------------------------

def test_worker_deregistration(
    registry,
    redis_db,
):

    worker_id = uuid4()

    registry.register(worker_id)

    assert registry.unregister(worker_id)

    assert not registry.is_alive(worker_id)

    assert not redis_db.exists(
        worker_heartbeat_key(worker_id)
    )

    assert not redis_db.sismember(
        REGISTERED_WORKERS_KEY,
        str(worker_id),
    )

    assert not registry.unregister(worker_id)


# --------------------------------------------------
# Test 8: Multiple Worker Registrations
# --------------------------------------------------

def test_multiple_workers(registry):

    worker_ids = [
        uuid4()
        for _ in range(3)
    ]

    for worker_id in worker_ids:

        registry.register(worker_id)

    registered_workers = (
        registry.list_registered_workers()
    )

    assert set(registered_workers) == set(
        worker_ids
    )

    for worker_id in worker_ids:

        assert registry.is_alive(worker_id)

    assert registry.unregister(worker_ids[0])

    assert not registry.is_alive(worker_ids[0])

    assert registry.is_alive(worker_ids[1])

    assert registry.is_alive(worker_ids[2])

    assert len(
        registry.list_registered_workers()
    ) == 2


# --------------------------------------------------
# Test 9: Invalid Heartbeat TTL
# --------------------------------------------------

@pytest.mark.parametrize(
    "ttl",
    [
        0,
        -1,
        1.5,
        True,
    ],
)
def test_invalid_heartbeat_ttl(redis_db, ttl):

    with pytest.raises(ValueError):

        WorkerRegistry(
            redis_db,
            ttl_seconds=ttl,
        )


# --------------------------------------------------
# Test 10: Invalid Registered Worker ID
# --------------------------------------------------

def test_invalid_registered_worker(
    registry,
    redis_db,
):

    redis_db.sadd(
        REGISTERED_WORKERS_KEY,
        "invalid-worker-id",
    )

    with pytest.raises(
        WorkerRegistryDataError
    ):

        registry.list_registered_workers()


# --------------------------------------------------
# Test 11: Invalid Worker Heartbeat Value
# --------------------------------------------------

def test_invalid_heartbeat_value(
    registry,
    redis_db,
):

    worker_id = uuid4()

    registry.register(worker_id)

    redis_db.set(
        worker_heartbeat_key(worker_id),
        "incorrect-worker-id",
        ex=10,
    )

    with pytest.raises(
        WorkerRegistryDataError
    ):

        registry.is_alive(worker_id)

    with pytest.raises(ResponseError):

        registry.refresh_heartbeat(worker_id)

    with pytest.raises(ResponseError):

        registry.unregister(worker_id)


# --------------------------------------------------
# Test 12: Invalid Redis Key Type
# --------------------------------------------------

def test_invalid_registered_key_type(
    registry,
    redis_db,
):

    worker_id = uuid4()

    redis_db.set(
        REGISTERED_WORKERS_KEY,
        "invalid-string-value",
    )

    with pytest.raises(ResponseError):

        registry.register(worker_id)

    assert not redis_db.exists(
        worker_heartbeat_key(worker_id)
    )