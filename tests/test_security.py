
import asyncio
import json

from uuid import uuid4

import pytest

from fastapi.testclient import TestClient

from starlette.responses import JSONResponse

from api.main import app
from api.security import (
    MAX_REQUEST_BODY_BYTES,
    SecurityMiddleware,
)

from common.config import get_settings
from common.models import JobStatus
from common.queue import TaskQueue
from common.worker_registry import WorkerRegistry
from concurrent.futures import ThreadPoolExecutor


TEST_ADMIN_TOKEN = "dtq-test-admin-token-phase-7-5"

SECRET_MARKER = "SENSITIVE-INPUT-DO-NOT-EXPOSE"


# ============================================================
# Test utilities
# ============================================================


def create_payload_of_size(
    target_size: int,
    character: str = "a",
) -> bytes:

    def serialize(value: str) -> bytes:

        return json.dumps(
            {
                "type": "echo",
                "data": {
                    "message": value,
                },
            },
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")

    empty_payload = serialize("")

    remaining_bytes = (
        target_size - len(empty_payload)
    )

    assert remaining_bytes >= 0

    character_size = len(
        character.encode("utf-8")
    )

    repetitions, remainder = divmod(
        remaining_bytes,
        character_size,
    )

    value = (
        character * repetitions
        + "a" * remainder
    )

    payload = serialize(value)

    assert len(payload) == target_size

    return payload


def assert_security_headers(response) -> None:

    assert response.headers[
        "X-Content-Type-Options"
    ] == "nosniff"

    assert response.headers[
        "X-Frame-Options"
    ] == "DENY"

    assert response.headers[
        "Referrer-Policy"
    ] == "no-referrer"

    assert response.headers[
        "Content-Security-Policy"
    ] == "frame-ancestors 'none'"

    assert response.headers[
        "Cache-Control"
    ] == "no-store"


# ============================================================
# Tests 1-2: Exact request size boundaries
# ============================================================


@pytest.mark.parametrize(
    ("payload_size", "expected_status"),
    [
        (MAX_REQUEST_BODY_BYTES, 202),
        (MAX_REQUEST_BODY_BYTES + 1, 413),
    ],
)
def test_request_body_size_boundary(
    client,
    assert_queue_invariants,
    payload_size,
    expected_status,
):

    stats_before = client.get(
        "/stats"
    ).json()

    payload = create_payload_of_size(
        payload_size
    )

    response = client.post(
        "/jobs",
        content=payload,
        headers={
            "Content-Type": "application/json",
        },
    )

    assert response.status_code == expected_status

    assert_security_headers(response)

    stats_after = client.get(
        "/stats"
    ).json()

    if expected_status == 202:

        assert (
            stats_after["total"]
            == stats_before["total"] + 1
        )

    else:

        assert stats_after == stats_before

    assert_queue_invariants()


# ============================================================
# Test 3: UTF-8 byte counting
# ============================================================


def test_request_limit_counts_bytes_not_characters(
    client,
    assert_queue_invariants,
):

    stats_before = client.get(
        "/stats"
    ).json()

    payload = create_payload_of_size(
        MAX_REQUEST_BODY_BYTES + 1,
        character="é",
    )

    # The character count is below the maximum,
    # but the UTF-8 byte count exceeds it.

    assert (
        len(payload.decode("utf-8"))
        < MAX_REQUEST_BODY_BYTES
    )

    assert (
        len(payload)
        > MAX_REQUEST_BODY_BYTES
    )

    response = client.post(
        "/jobs",
        content=payload,
        headers={
            "Content-Type": "application/json",
        },
    )

    assert response.status_code == 413

    assert client.get(
        "/stats"
    ).json() == stats_before

    assert_queue_invariants()


# ============================================================
# Tests 4-9: Direct ASGI request-stream verification
# ============================================================


@pytest.mark.parametrize(
    (
        "declared_length",
        "chunks",
        "expected_status",
        "expected_reads",
    ),
    [
        pytest.param(
            None,
            [b"1234", b"5678"],
            200,
            2,
            id="exact-stream-limit",
        ),
        pytest.param(
            None,
            [b"1234", b"56789"],
            413,
            2,
            id="oversized-stream-without-length",
        ),
        pytest.param(
            b"4",
            [b"1234", b"56789"],
            413,
            2,
            id="underreported-content-length",
        ),
        pytest.param(
            b"9",
            [b"123456789"],
            413,
            0,
            id="early-rejection",
        ),
        pytest.param(
            b"invalid",
            [b"1234"],
            400,
            0,
            id="invalid-content-length",
        ),
        pytest.param(
            b"-1",
            [b"1234"],
            400,
            0,
            id="negative-content-length",
        ),
    ],
)
def test_asgi_stream_size_validation(
    declared_length,
    chunks,
    expected_status,
    expected_reads,
):

    sent_messages = []

    received_chunks = iter(chunks)

    downstream_bodies = []

    read_count = 0

    raw_headers = []

    if declared_length is not None:

        raw_headers.append(
            (
                b"content-length",
                declared_length,
            )
        )

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/jobs",
        "headers": raw_headers,
    }

    async def receive():

        nonlocal read_count

        chunk = next(
            received_chunks
        )

        read_count += 1

        return {
            "type": "http.request",
            "body": chunk,
            "more_body": (
                read_count < len(chunks)
            ),
        }

    async def send(message):

        sent_messages.append(
            message
        )

    async def downstream_app(
        scope,
        receive,
        send,
    ):

        message = await receive()

        assert message["type"] == "http.request"

        assert message["more_body"] is False

        downstream_bodies.append(
            message["body"]
        )

        response = JSONResponse(
            {"accepted": True}
        )

        await response(
            scope,
            receive,
            send,
        )

    middleware = SecurityMiddleware(
        downstream_app,
        max_body_bytes=8,
    )

    def run_middleware():

        asyncio.run(
            middleware(
                scope,
                receive,
                send,
            )
        )

    with ThreadPoolExecutor(
        max_workers=1
    ) as executor:

        executor.submit(
            run_middleware
        ).result(timeout=10)

    response_start = next(
        message
        for message in sent_messages
        if message["type"] == "http.response.start"
    )

    assert (
        response_start["status"]
        == expected_status
    )

    assert read_count == expected_reads

    if expected_status == 200:

        assert downstream_bodies == [
            b"".join(chunks)
        ]

    else:

        assert downstream_bodies == []


# ============================================================
# Tests 10-13: Invalid job submission
# ============================================================


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(
            {},
            id="missing-job-type",
        ),
        pytest.param(
            {
                "type": 123,
                "data": {},
            },
            id="wrong-type-field",
        ),
        pytest.param(
            {
                "type": "INVALID TASK",
                "data": {},
            },
            id="invalid-task-name",
        ),
        pytest.param(
            {
                "type": "add",
                "data": {
                    "a": 1,
                    "b": 2,
                },
                "status": "DONE",
            },
            id="internal-field-injection",
        ),
    ],
)
def test_invalid_job_submission_preserves_queue(
    client,
    assert_queue_invariants,
    payload,
):

    stats_before = client.get(
        "/stats"
    ).json()

    response = client.post(
        "/jobs",
        json=payload,
    )

    assert response.status_code == 422

    assert client.get(
        "/stats"
    ).json() == stats_before

    assert_queue_invariants()


# ============================================================
# Test 14: Malformed JSON
# ============================================================


def test_malformed_json_does_not_create_job(
    client,
    assert_queue_invariants,
):

    stats_before = client.get(
        "/stats"
    ).json()

    response = client.post(
        "/jobs",
        content=b'{"type":"add","data":',
        headers={
            "Content-Type": "application/json",
        },
    )

    assert response.status_code == 422

    assert client.get(
        "/stats"
    ).json() == stats_before

    assert_queue_invariants()


# ============================================================
# Tests 15-17: Invalid URL and query parameters
# ============================================================


@pytest.mark.parametrize(
    "endpoint",
    [
        "/jobs/not-a-valid-uuid",
        "/jobs?status=invalid",
        "/monitoring/jobs?limit=0",
    ],
)
def test_invalid_request_parameters(
    client,
    endpoint,
):

    response = client.get(
        endpoint
    )

    assert response.status_code == 422

    assert_security_headers(response)


# ============================================================
# Test 18: Sensitive input is not returned
# ============================================================


def test_validation_error_does_not_expose_input(
    client,
):

    response = client.post(
        "/jobs",
        json={
            "type": SECRET_MARKER,
            "data": {},
        },
    )

    assert response.status_code == 422

    assert SECRET_MARKER not in response.text

    assert "Traceback" not in response.text


# ============================================================
# Tests 19-22: Security headers
# ============================================================


@pytest.mark.parametrize(
    ("endpoint", "expected_status"),
    [
        ("/health", 200),
        ("/docs", 200),
        ("/dashboard/", 200),
        ("/jobs/not-a-valid-uuid", 422),
    ],
)
def test_http_security_headers(
    client,
    endpoint,
    expected_status,
):

    response = client.get(
        endpoint
    )

    assert response.status_code == expected_status

    assert_security_headers(response)


# ============================================================
# Administrative API fixture
# ============================================================


@pytest.fixture
def admin_client(
    redis_url,
    monkeypatch,
):

    monkeypatch.setenv(
        "DTQ_REDIS_URL",
        redis_url,
    )

    monkeypatch.setenv(
        "DTQ_DLQ_ADMIN_TOKEN",
        TEST_ADMIN_TOKEN,
    )

    monkeypatch.setenv(
        "DTQ_MAX_ATTEMPTS",
        "1",
    )

    get_settings.cache_clear()

    try:

        with TestClient(
            app,
            raise_server_exceptions=False,
        ) as test_client:

            yield test_client

    finally:

        get_settings.cache_clear()


# ============================================================
# Test 23: Unauthorized redrive cannot modify queue
# ============================================================


def test_unauthorized_redrive_preserves_queue_state(
    admin_client,
    redis_db,
    assert_queue_invariants,
):

    response = admin_client.post(
        "/jobs",
        json={
            "type": "fail",
            "data": {},
        },
    )

    assert response.status_code == 202

    source_job_id = response.json()["id"]

    queue = TaskQueue(
        redis_db
    )

    registry = WorkerRegistry(
        redis_db,
        ttl_seconds=120,
    )

    worker_id = uuid4()

    registry.register(
        worker_id
    )

    claimed_job = queue.claim_job(
        worker_id
    )

    assert claimed_job is not None

    assert str(
        claimed_job.id
    ) == source_job_id

    assert claimed_job.claim_token is not None

    failed_job = queue.fail_job(
        job_id=source_job_id,
        worker_id=worker_id,
        claim_token=claimed_job.claim_token,
        error="Security test failure",
    )

    assert failed_job.status == JobStatus.FAILED

    assert_queue_invariants()

    valid_headers = {
        "X-DTQ-Admin-Token": TEST_ADMIN_TOKEN,
    }

    unauthorized_headers = (
        {},
        {
            "X-DTQ-Admin-Token": "incorrect-token",
        },
        {
            "X-DTQ-Admin-Token": TEST_ADMIN_TOKEN[:-1],
        },
    )

    stats_before = admin_client.get(
        "/stats"
    ).json()

    dlq_before = admin_client.get(
        f"/dlq/{source_job_id}",
        headers=valid_headers,
    )

    assert dlq_before.status_code == 200

    for headers in unauthorized_headers:

        # Unauthorized DLQ inspection.

        response = admin_client.get(
            "/dlq",
            headers=headers,
        )

        assert response.status_code == 403

        # Unauthorized redrive.

        response = admin_client.post(
            f"/dlq/{source_job_id}/redrive",
            headers=headers,
        )

        assert response.status_code == 403

        assert TEST_ADMIN_TOKEN not in response.text

        # Unauthorized requests must not
        # modify the queue or the failed job.

        assert admin_client.get(
            "/stats"
        ).json() == stats_before

        current_job = queue.get_job(
            source_job_id
        )

        assert current_job.status == JobStatus.FAILED

        assert_queue_invariants()

    # The correctly authenticated request
    # must still work.

    response = admin_client.post(
        f"/dlq/{source_job_id}/redrive",
        headers=valid_headers,
    )

    assert response.status_code == 202

    new_job_id = response.json()["job_id"]

    assert new_job_id != source_job_id

    new_job = queue.get_job(
        new_job_id
    )

    assert new_job.status == JobStatus.PENDING

    assert new_job.attempts == 0

    assert queue.get_job(
        source_job_id
    ).status == JobStatus.FAILED

    assert_queue_invariants()

def run_asgi_middleware(
    middleware,
    scope,
    receive,
    send,
):

    def execute():

        asyncio.run(
            middleware(
                scope,
                receive,
                send,
            )
        )

    with ThreadPoolExecutor(
        max_workers=1
    ) as executor:

        executor.submit(
            execute
        ).result(timeout=10)


# ============================================================
# Test 24: Invalid middleware body size configuration
# ============================================================


def test_invalid_middleware_body_limit():

    async def downstream_app(
        scope,
        receive,
        send,
    ):

        pass

    with pytest.raises(
        ValueError,
        match="Maximum request body size must be positive",
    ):

        SecurityMiddleware(
            downstream_app,
            max_body_bytes=0,
        )


# ============================================================
# Test 25: Client disconnects before submitting complete body
# ============================================================


def test_client_disconnect_during_request_body():

    incoming_messages = iter(
        [
            {
                "type": "http.request",
                "body": b"1234",
                "more_body": True,
            },
            {
                "type": "http.disconnect",
            },
        ]
    )

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/jobs",
        "headers": [],
    }

    async def receive():

        return next(
            incoming_messages
        )

    async def send(message):

        pytest.fail(
            "Middleware must not send a response "
            "after client disconnection."
        )

    async def downstream_app(
        scope,
        receive,
        send,
    ):

        pytest.fail(
            "Disconnected request must not reach "
            "the downstream application."
        )

    middleware = SecurityMiddleware(
        downstream_app,
        max_body_bytes=8,
    )

    run_asgi_middleware(
        middleware,
        scope,
        receive,
        send,
    )


# ============================================================
# Test 26: Forward ASGI events after request body replay
# ============================================================


def test_replay_receive_forwards_subsequent_events():

    incoming_messages = iter(
        [
            {
                "type": "http.request",
                "body": b"1234",
                "more_body": False,
            },
            {
                "type": "http.disconnect",
            },
        ]
    )

    received_messages = []

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/jobs",
        "headers": [],
    }

    async def receive():

        return next(
            incoming_messages
        )

    async def send(message):

        pass

    async def downstream_app(
        scope,
        receive,
        send,
    ):

        received_messages.append(
            await receive()
        )

        received_messages.append(
            await receive()
        )

    middleware = SecurityMiddleware(
        downstream_app,
        max_body_bytes=8,
    )

    run_asgi_middleware(
        middleware,
        scope,
        receive,
        send,
    )

    assert received_messages == [
        {
            "type": "http.request",
            "body": b"1234",
            "more_body": False,
        },
        {
            "type": "http.disconnect",
        },
    ]
