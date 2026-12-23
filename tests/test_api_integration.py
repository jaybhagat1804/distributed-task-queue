import shutil
import socket
import subprocess
import time
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from redis import Redis
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError,
    RedisError,
)

from api.main import app

from common.config import get_settings
from common.queue import (
    JobAlreadyExistsError,
    QueueDataError,
)


# --------------------------------------------------
# Test Configuration
# --------------------------------------------------

TEST_PAYLOAD = {
    "type": "add",
    "data": {
        "a": 10,
        "b": 20,
    },
}


# --------------------------------------------------
# Find an Available TCP Port
# --------------------------------------------------

def find_available_port() -> int:

    with socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    ) as sock:

        sock.bind(("127.0.0.1", 0))

        return sock.getsockname()[1]


# --------------------------------------------------
# Temporary Redis Server Fixture
# --------------------------------------------------

@pytest.fixture
def redis_url(tmp_path):

    redis_executable = shutil.which("redis-server")

    if redis_executable is None:

        pytest.fail("redis-server executable was not found.")

    port = find_available_port()

    log_path = tmp_path / "redis.log"

    with log_path.open("w") as log_file:

        process = subprocess.Popen(
            [
                redis_executable,
                "--bind", "127.0.0.1",
                "--port", str(port),
                "--protected-mode", "yes",
                "--save", "",
                "--appendonly", "no",
                "--daemonize", "no",
                "--dir", str(tmp_path),
            ],
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )

        redis_client = Redis(
            host="127.0.0.1",
            port=port,
            socket_connect_timeout=0.2,
            socket_timeout=0.2,
        )

        try:

            deadline = time.monotonic() + 5

            while time.monotonic() < deadline:

                if process.poll() is not None:

                    pytest.fail(
                        "Temporary Redis process exited unexpectedly."
                    )

                try:

                    if redis_client.ping():

                        server_info = redis_client.info("server")

                        if server_info["process_id"] != process.pid:

                            pytest.fail(
                                "Connected to an unexpected Redis process."
                            )

                        break

                except RedisError:

                    time.sleep(0.05)

            else:

                pytest.fail("Temporary Redis server did not start.")

            yield f"redis://127.0.0.1:{port}/0"

        finally:

            redis_client.close()

            if process.poll() is None:

                process.terminate()

                try:

                    process.wait(timeout=5)

                except subprocess.TimeoutExpired:

                    process.kill()
                    process.wait()


# --------------------------------------------------
# FastAPI Test Client Fixture
# --------------------------------------------------

@pytest.fixture
def client(redis_url, monkeypatch):

    monkeypatch.setenv("DTQ_REDIS_URL", redis_url)

    monkeypatch.setenv("DTQ_MAX_ATTEMPTS", "3")

    get_settings.cache_clear()

    try:

        with TestClient(
            app,
            raise_server_exceptions=False,
        ) as test_client:

            yield test_client

    finally:

        get_settings.cache_clear()


# --------------------------------------------------
# Helper Function: Submit a Job
# --------------------------------------------------

def submit_job(client: TestClient) -> dict:

    response = client.post(
        "/jobs",
        json=TEST_PAYLOAD,
    )

    assert response.status_code == 202, response.text

    return response.json()


# --------------------------------------------------
# Test 1: Health Endpoint
# --------------------------------------------------

def test_health_endpoint(client):

    response = client.get("/health")

    assert response.status_code == 200

    assert response.json() == {
        "status": "healthy"
    }


# --------------------------------------------------
# Test 2: Readiness Endpoint
# --------------------------------------------------

def test_readiness_endpoint(client):

    response = client.get("/ready")

    assert response.status_code == 200

    assert response.json() == {
        "status": "ready",
        "redis": "connected",
    }


# --------------------------------------------------
# Test 3: Empty Queue Statistics
# --------------------------------------------------

def test_empty_queue_statistics(client):

    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json() == {
        "pending": 0,
        "running": 0,
        "done": 0,
        "failed": 0,
        "total": 0,
    }


# --------------------------------------------------
# Test 4: Successful Job Submission
# --------------------------------------------------

def test_create_job(client):

    job = submit_job(client)

    assert "id" in job

    assert job["type"] == "add"

    assert job["data"] == {
        "a": 10,
        "b": 20,
    }

    assert job["status"] == "PENDING"

    assert job["attempts"] == 0

    assert job["max_attempts"] == 3

    assert job["result"] is None

    assert job["started_at"] is None

    assert job["completed_at"] is None

    assert "worker_id" not in job

    assert "claim_token" not in job

    assert "error" not in job


# --------------------------------------------------
# Test 5: Unique Job IDs
# --------------------------------------------------

def test_unique_job_ids(client):

    first_job = submit_job(client)

    second_job = submit_job(client)

    assert first_job["id"] != second_job["id"]


# --------------------------------------------------
# Test 6: Retrieve an Existing Job
# --------------------------------------------------

def test_get_job(client):

    submitted_job = submit_job(client)

    job_id = submitted_job["id"]

    response = client.get(f"/jobs/{job_id}")

    assert response.status_code == 200

    assert response.json() == submitted_job


# --------------------------------------------------
# Test 7: Nonexistent Job
# --------------------------------------------------

def test_job_not_found(client):

    unknown_id = uuid4()

    response = client.get(f"/jobs/{unknown_id}")

    assert response.status_code == 404

    assert "not found" in response.json()["detail"]


# --------------------------------------------------
# Test 8: Invalid UUID
# --------------------------------------------------

def test_invalid_job_id(client):

    response = client.get("/jobs/invalid-uuid")

    assert response.status_code == 422

    assert response.json()["detail"][0]["loc"] == [
        "path",
        "job_id",
    ]


# --------------------------------------------------
# Test 9: List All Jobs
# --------------------------------------------------

def test_list_jobs(client):

    first_job = submit_job(client)

    second_job = submit_job(client)

    response = client.get("/jobs")

    assert response.status_code == 200

    jobs = response.json()

    assert len(jobs) == 2

    returned_ids = {
        job["id"]
        for job in jobs
    }

    assert returned_ids == {
        first_job["id"],
        second_job["id"],
    }


# --------------------------------------------------
# Test 10: Pending Job Filtering
# --------------------------------------------------

def test_pending_job_filter(client):

    submit_job(client)
    submit_job(client)

    response = client.get(
        "/jobs",
        params={"status": "PENDING"},
    )

    assert response.status_code == 200

    jobs = response.json()

    assert len(jobs) == 2

    assert all(
        job["status"] == "PENDING"
        for job in jobs
    )


# --------------------------------------------------
# Test 11: Empty Status Filters
# --------------------------------------------------

@pytest.mark.parametrize(
    "job_status",
    ["RUNNING", "DONE", "FAILED"],
)
def test_empty_status_filters(client, job_status):

    submit_job(client)

    response = client.get(
        "/jobs",
        params={"status": job_status},
    )

    assert response.status_code == 200

    assert response.json() == []


# --------------------------------------------------
# Test 12: Invalid Status Filter
# --------------------------------------------------

@pytest.mark.parametrize(
    "job_status",
    ["INVALID", "pending", "COMPLETED"],
)
def test_invalid_status_filter(client, job_status):

    response = client.get(
        "/jobs",
        params={"status": job_status},
    )

    assert response.status_code == 422


# --------------------------------------------------
# Test 13: Invalid Job Submission
# --------------------------------------------------

@pytest.mark.parametrize(
    "payload",
    [
        {"type": "add"},

        {"data": {"a": 10, "b": 20}},

        {
            "type": "ADD",
            "data": {"a": 10, "b": 20},
        },

        {
            "type": "add",
            "data": {"a": 10, "b": 20},
            "status": "DONE",
        },

        {
            "type": "add",
            "data": {"a": 10, "b": 20},
            "attempts": 100,
        },
    ],
)
def test_invalid_job_submission(client, payload):

    response = client.post(
        "/jobs",
        json=payload,
    )

    assert response.status_code == 422

    errors = response.json()["detail"]

    assert isinstance(errors, list)

    assert len(errors) > 0

    for error in errors:

        assert "type" in error
        assert "loc" in error
        assert "msg" in error

        assert "input" not in error
        assert "ctx" not in error

    stats = client.get("/stats").json()

    assert stats["total"] == 0


# --------------------------------------------------
# Test 14: Malformed JSON
# --------------------------------------------------

def test_malformed_json(client):

    response = client.post(
        "/jobs",
        content='{"type": "add", "data": ',
        headers={
            "Content-Type": "application/json"
        },
    )

    assert response.status_code == 422


# --------------------------------------------------
# Test 15: Non-finite JSON Numbers
# --------------------------------------------------

@pytest.mark.parametrize(
    "invalid_number",
    ["NaN", "Infinity", "-Infinity"],
)
def test_non_finite_json_numbers(client, invalid_number):

    payload = (
        '{"type":"add","data":{"a":'
        + invalid_number
        + '}}'
    )

    response = client.post(
        "/jobs",
        content=payload,
        headers={
            "Content-Type": "application/json"
        },
    )

    assert response.status_code == 422

    stats = client.get("/stats").json()

    assert stats["total"] == 0


# --------------------------------------------------
# Test 16: Statistics After Job Submission
# --------------------------------------------------

def test_statistics_after_submission(client):

    submit_job(client)
    submit_job(client)
    submit_job(client)

    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json() == {
        "pending": 3,
        "running": 0,
        "done": 0,
        "failed": 0,
        "total": 3,
    }


# --------------------------------------------------
# Test 17: Duplicate Job Exception Handling
# --------------------------------------------------

def test_duplicate_job_error(client, monkeypatch):

    def raise_duplicate_error(job):

        raise JobAlreadyExistsError(
            "Simulated duplicate job."
        )

    monkeypatch.setattr(
        app.state.queue,
        "enqueue",
        raise_duplicate_error,
    )

    response = client.post(
        "/jobs",
        json=TEST_PAYLOAD,
    )

    assert response.status_code == 409

    assert response.json() == {
        "detail": "Job already exists."
    }


# --------------------------------------------------
# Test 18: Redis Unavailable During Retrieval
# --------------------------------------------------

@pytest.mark.parametrize(
    "exception_type",
    [RedisConnectionError, RedisTimeoutError],
)
def test_redis_unavailable(
    client,
    monkeypatch,
    exception_type,
):

    def raise_redis_error(*args, **kwargs):

        raise exception_type(
            "Simulated Redis failure."
        )

    monkeypatch.setattr(
        app.state.queue,
        "get_stats",
        raise_redis_error,
    )

    response = client.get("/stats")

    assert response.status_code == 503

    assert response.json() == {
        "detail": "Queue is temporarily unavailable."
    }


# --------------------------------------------------
# Test 19: Redis Timeout During Submission
# --------------------------------------------------

def test_submission_timeout(client, monkeypatch):

    def raise_timeout_error(job):

        raise RedisTimeoutError(
            "Simulated submission timeout."
        )

    monkeypatch.setattr(
        app.state.queue,
        "enqueue",
        raise_timeout_error,
    )

    response = client.post(
        "/jobs",
        json=TEST_PAYLOAD,
    )

    assert response.status_code == 503

    assert "outcome is uncertain" in response.json()["detail"]


# --------------------------------------------------
# Test 20: Internal Queue Error
# --------------------------------------------------

def test_queue_data_error(client, monkeypatch):

    def raise_queue_error(*args, **kwargs):

        raise QueueDataError(
            "Internal queue diagnostic information."
        )

    monkeypatch.setattr(
        app.state.queue,
        "get_stats",
        raise_queue_error,
    )

    response = client.get("/stats")

    assert response.status_code == 500

    assert response.json() == {
        "detail": "Internal queue error."
    }

    assert "diagnostic" not in response.text


# --------------------------------------------------
# Test 21: Unexpected Internal Error
# --------------------------------------------------

def test_unexpected_server_error(client, monkeypatch):

    def raise_unexpected_error(*args, **kwargs):

        raise RuntimeError(
            "Internal implementation details."
        )

    monkeypatch.setattr(
        app.state.queue,
        "get_stats",
        raise_unexpected_error,
    )

    response = client.get("/stats")

    assert response.status_code == 500

    assert response.json() == {
        "detail": "Internal server error."
    }

    assert "implementation details" not in response.text


# --------------------------------------------------
# Test 22: Readiness Failure
# --------------------------------------------------

def test_readiness_failure(client, monkeypatch):

    def raise_connection_error(*args, **kwargs):

        raise RedisConnectionError(
            "Simulated Redis unavailability."
        )

    monkeypatch.setattr(
        app.state.redis,
        "ping",
        raise_connection_error,
    )

    readiness_response = client.get("/ready")

    health_response = client.get("/health")

    assert readiness_response.status_code == 503

    assert health_response.status_code == 200

    assert health_response.json() == {
        "status": "healthy"
    }


# --------------------------------------------------
# Test 23: All Job States and Statistics
# --------------------------------------------------

def test_all_job_states_and_statistics(client):

    queue = app.state.queue

    worker_id = uuid4()

    # Create and complete a job
    done_job = submit_job(client)

    claimed_job = queue.claim_job(worker_id)

    assert claimed_job is not None

    assert str(claimed_job.id) == done_job["id"]

    queue.complete_job(
        job_id=claimed_job.id,
        worker_id=worker_id,
        claim_token=claimed_job.claim_token,
        result=30,
    )

    # Create a job and exhaust all attempts
    failed_job = submit_job(client)

    for _ in range(failed_job["max_attempts"]):

        claimed_job = queue.claim_job(worker_id)

        assert claimed_job is not None

        assert str(claimed_job.id) == failed_job["id"]

        queue.fail_job(
            job_id=claimed_job.id,
            worker_id=worker_id,
            claim_token=claimed_job.claim_token,
            error="Simulated task failure.",
        )

    # Create and claim a running job
    running_job = submit_job(client)

    claimed_job = queue.claim_job(worker_id)

    assert claimed_job is not None

    assert str(claimed_job.id) == running_job["id"]

    # Create a pending job
    pending_job = submit_job(client)

    expected_jobs = {
        "PENDING": pending_job["id"],
        "RUNNING": running_job["id"],
        "DONE": done_job["id"],
        "FAILED": failed_job["id"],
    }

    # Verify every status filter
    for job_status, job_id in expected_jobs.items():

        response = client.get(
            "/jobs",
            params={"status": job_status},
        )

        assert response.status_code == 200

        jobs = response.json()

        assert len(jobs) == 1

        assert jobs[0]["id"] == job_id

        assert jobs[0]["status"] == job_status

    # Verify the completed job result
    response = client.get(
        f"/jobs/{done_job['id']}"
    )

    assert response.json()["result"] == 30

    # Verify final statistics
    response = client.get("/stats")

    assert response.status_code == 200

    assert response.json() == {
        "pending": 1,
        "running": 1,
        "done": 1,
        "failed": 1,
        "total": 4,
    }