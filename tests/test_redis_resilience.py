import os
import shutil
import socket
import subprocess
import sys
import time

from contextlib import ExitStack, contextmanager
from pathlib import Path

import pytest

from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.retry import Retry

from uuid import uuid4

from common.constants import REGISTERED_WORKERS_KEY

SERVICE_MODULES = (
    "worker.main",
    "scheduler.main",
    "reaper.main",
)

STARTUP_TIMEOUT = 15
SERVICE_EXIT_TIMEOUT = 20


# ============================================================
# Test utilities
# ============================================================


def allocate_port() -> int:

    with socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    ) as sock:

        sock.bind(("127.0.0.1", 0))

        return sock.getsockname()[1]


def create_test_redis_client(
    url: str,
    socket_timeout: float = 5.0,
) -> Redis:

    return Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=0.5,
        socket_timeout=socket_timeout,
        retry=Retry(NoBackoff(), 0),
    )


def read_logs(log_path: Path) -> str:

    if not log_path.exists():
        return ""

    return log_path.read_text(
        encoding="utf-8",
        errors="replace",
    )


def build_service_environment(
    redis_url: str,
) -> dict[str, str]:

    env = os.environ.copy()

    env.update(
        {
            "DTQ_REDIS_URL": redis_url,
            "DTQ_WORKER_POLL_INTERVAL_SECONDS": "0.1",
            "DTQ_SCHEDULER_INTERVAL_SECONDS": "0.1",
            "DTQ_REAPER_INTERVAL_SECONDS": "1",
        }
    )

    return env


# ============================================================
# Controllable Redis server
# ============================================================


class ControllableRedisServer:

    def __init__(
        self,
        directory: Path,
        process_launcher,
        stack: ExitStack,
    ):

        self.directory = directory

        self.process_launcher = process_launcher

        self.stack = stack

        self.port = allocate_port()

        self.url = (
            f"redis://127.0.0.1:{self.port}/0"
        )

        self.process = None

        self.start_count = 0

    def start(self) -> None:

        if (
            self.process is not None
            and self.process.poll() is None
        ):
            raise RuntimeError(
                "Test Redis server is already running."
            )

        executable = shutil.which("redis-server")

        if executable is None:

            raise RuntimeError(
                "redis-server executable was not found."
            )

        self.start_count += 1

        log_path = (
            self.directory
            / f"redis-{self.start_count}.log"
        )

        command = [
            executable,
            "--bind",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--protected-mode",
            "yes",
            "--daemonize",
            "no",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            str(self.directory),
            "--dbfilename",
            "dump.rdb",
        ]

        self.process = self.stack.enter_context(
            self.process_launcher(
                command=command,
                env=os.environ.copy(),
                log_path=log_path,
            )
        )

        probe = create_test_redis_client(
            self.url,
            socket_timeout=0.5,
        )

        deadline = (
            time.monotonic() + STARTUP_TIMEOUT
        )

        try:

            while time.monotonic() < deadline:

                if self.process.poll() is not None:

                    raise RuntimeError(
                        "Test Redis exited during startup.\n"
                        f"{read_logs(log_path)}"
                    )

                try:

                    if probe.ping():

                        server_info = probe.info("server")

                        actual_pid = int(
                            server_info["process_id"]
                        )

                        if actual_pid != self.process.pid:

                            raise RuntimeError(
                                "Connected Redis process does "
                                "not belong to this test."
                            )

                        return

                except (
                    RedisConnectionError,
                    RedisTimeoutError,
                ):

                    time.sleep(0.05)

            raise RuntimeError(
                "Test Redis did not become ready.\n"
                f"{read_logs(log_path)}"
            )

        finally:

            probe.close()

    def stop(
        self,
        *,
        crash: bool = False,
    ) -> None:

        if self.process is None:

            return

        if self.process.poll() is not None:

            return

        if crash:

            self.process.kill()

        else:

            self.process.terminate()

        self.process.wait(timeout=10)

    @contextmanager
    def unavailable(self):

        self.stop(crash=True)

        try:

            yield

        finally:

            self.start()


# ============================================================
# Fixtures
# ============================================================


@pytest.fixture
def controllable_redis(
    tmp_path,
    managed_service_process,
):

    with ExitStack() as stack:

        server = ControllableRedisServer(
            directory=tmp_path,
            process_launcher=managed_service_process,
            stack=stack,
        )

        server.start()

        yield server


@pytest.fixture
def redis_url(controllable_redis):

    return controllable_redis.url


@pytest.fixture
def unavailable_redis_url():

    with socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM,
    ) as sock:

        sock.bind(("127.0.0.1", 0))

        port = sock.getsockname()[1]

        # Reserve the port without listening on it.

        yield f"redis://127.0.0.1:{port}/0"


# ============================================================
# Background service helpers
# ============================================================


def wait_for_service_activity(
    redis_db,
    process,
    module: str,
    log_path: Path,
) -> None:

    deadline = (
        time.monotonic() + STARTUP_TIMEOUT
    )

    # Verify the Reaper through actual recovery activity.

    if module == "reaper.main":

        expired_worker_id = str(uuid4())

        # Simulate a registered worker whose
        # heartbeat has already expired.

        redis_db.sadd(
            REGISTERED_WORKERS_KEY,
            expired_worker_id,
        )

        while time.monotonic() < deadline:

            if process.poll() is not None:

                raise AssertionError(
                    f"{module} exited before Redis failure.\n"
                    f"{read_logs(log_path)}"
                )

            if not redis_db.sismember(
                REGISTERED_WORKERS_KEY,
                expired_worker_id,
            ):

                return

            time.sleep(0.05)

        raise AssertionError(
            "Reaper did not remove expired worker.\n"
            f"{read_logs(log_path)}"
        )

    # Verify Worker and Scheduler through Redis activity.

    observer_id = int(
        redis_db.client_id()
    )

    expected_commands = {
        "worker.main": {
            "lindex",
            "eval",
            "evalsha",
        },
        "scheduler.main": {
            "time",
            "zrange",
            "zrangebyscore",
        },
    }

    while time.monotonic() < deadline:

        if process.poll() is not None:

            raise AssertionError(
                f"{module} exited before Redis failure.\n"
                f"{read_logs(log_path)}"
            )

        connections = redis_db.client_list()

        for connection in connections:

            connection_id = int(
                connection["id"]
            )

            command = str(
                connection.get("cmd", "")
            ).lower()

            if connection_id == observer_id:

                continue

            if command in expected_commands[module]:

                return

        time.sleep(0.05)

    raise AssertionError(
        f"{module} did not show Redis activity.\n"
        f"{read_logs(log_path)}"
    )

def assert_service_failed(
    process,
    log_path: Path,
) -> None:

    try:

        exit_code = process.wait(
            timeout=SERVICE_EXIT_TIMEOUT
        )

    except subprocess.TimeoutExpired:

        pytest.fail(
            "Service did not exit after Redis failure.\n"
            f"{read_logs(log_path)}"
        )

    logs = read_logs(log_path)

    assert exit_code == 1, logs

    assert "ConnectionError" in logs, logs


# ============================================================
# Tests 1-3: Redis unavailable during service startup
# ============================================================


@pytest.mark.parametrize(
    "module",
    SERVICE_MODULES,
)
def test_service_startup_fails_when_redis_unavailable(
    module,
    unavailable_redis_url,
    managed_service_process,
    tmp_path,
):

    log_path = (
        tmp_path / f"{module}-startup.log"
    )

    with managed_service_process(
        command=[
            sys.executable,
            "-m",
            module,
        ],
        env=build_service_environment(
            unavailable_redis_url
        ),
        log_path=log_path,
    ) as process:

        assert_service_failed(
            process,
            log_path,
        )


# ============================================================
# Tests 4-6: Redis crashes during service operation
# ============================================================


@pytest.mark.parametrize(
    "module",
    SERVICE_MODULES,
)
def test_running_service_fails_when_redis_crashes(
    module,
    controllable_redis,
    managed_service_process,
    tmp_path,
):

    log_path = (
        tmp_path / f"{module}-runtime.log"
    )

    observer = create_test_redis_client(
        controllable_redis.url
    )

    try:

        with managed_service_process(
            command=[
                sys.executable,
                "-m",
                module,
            ],
            env=build_service_environment(
                controllable_redis.url
            ),
            log_path=log_path,
        ) as process:

            wait_for_service_activity(
                redis_db=observer,
                process=process,
                module=module,
                log_path=log_path,
            )

            assert process.poll() is None

            # Simulate an abrupt Redis process failure.

            controllable_redis.stop(
                crash=True
            )

            assert_service_failed(
                process,
                log_path,
            )

    finally:

        observer.close()


# ============================================================
# Test 7: API outage handling and recovery
# ============================================================


def test_api_recovers_after_redis_outage(
    client,
    controllable_redis,
):

    assert client.get(
        "/health"
    ).status_code == 200

    assert client.get(
        "/ready"
    ).status_code == 200

    response = client.post(
        "/jobs",
        json={
            "type": "add",
            "data": {
                "a": 10,
                "b": 20,
            },
        },
    )

    assert response.status_code == 202

    job_id = response.json()["id"]

    with controllable_redis.unavailable():

        # Liveness must not depend on Redis.

        health_response = client.get(
            "/health"
        )

        assert health_response.status_code == 200

        assert health_response.json() == {
            "status": "healthy"
        }

        # Readiness and Redis-dependent requests
        # must fail with Service Unavailable.

        endpoints = (
            "/ready",
            "/jobs",
            f"/jobs/{job_id}",
            "/stats",
            "/monitoring/stats",
            "/monitoring/workers",
            "/monitoring/jobs?limit=20",
        )

        for endpoint in endpoints:

            response = client.get(endpoint)

            assert response.status_code == 503, (
                f"{endpoint}: {response.text}"
            )

        submission = client.post(
            "/jobs",
            json={
                "type": "add",
                "data": {
                    "a": 100,
                    "b": 200,
                },
            },
        )

        assert submission.status_code == 503

    # The same API application should recover
    # after Redis becomes available again.

    assert client.get(
        "/health"
    ).status_code == 200

    assert client.get(
        "/ready"
    ).status_code == 200

    submission = client.post(
        "/jobs",
        json={
            "type": "add",
            "data": {
                "a": 5,
                "b": 15,
            },
        },
    )

    assert submission.status_code == 202

    recovered_job_id = submission.json()["id"]

    assert client.get(
        f"/jobs/{recovered_job_id}"
    ).status_code == 200

    assert client.get(
        "/stats"
    ).status_code == 200


# ============================================================
# Test 8: Job data restoration from a Redis snapshot
# ============================================================


def test_saved_jobs_survive_redis_restart(
    client,
    redis_db,
    controllable_redis,
    assert_queue_invariants,
):

    response = client.post(
        "/jobs",
        json={
            "type": "add",
            "data": {
                "a": 25,
                "b": 75,
            },
        },
    )

    assert response.status_code == 202

    job_id = response.json()["id"]

    original_job = client.get(
        f"/jobs/{job_id}"
    ).json()

    assert original_job["status"] == "PENDING"

    # Explicitly persist the current Redis dataset.

    assert redis_db.save()

    assert (
        controllable_redis.directory / "dump.rdb"
    ).is_file()

    assert_queue_invariants()

    with controllable_redis.unavailable():

        assert client.get(
            "/ready"
        ).status_code == 503

    assert client.get(
        "/ready"
    ).status_code == 200

    restored_response = client.get(
        f"/jobs/{job_id}"
    )

    assert restored_response.status_code == 200

    assert restored_response.json() == original_job

    assert_queue_invariants()


# ============================================================
# Test 9: Redis client connection interruption
# ============================================================


def test_redis_client_reconnects_after_disconnect(
    controllable_redis,
):

    connection = create_test_redis_client(
        controllable_redis.url
    )

    observer = create_test_redis_client(
        controllable_redis.url
    )

    try:

        assert connection.ping()

        old_client_id = connection.client_id()

        killed_connections = (
            observer.execute_command(
                "CLIENT",
                "KILL",
                "ID",
                old_client_id,
            )
        )

        assert killed_connections == 1

        # Depending on when the closed socket is
        # detected, the first operation may either
        # reconnect or raise ConnectionError.

        try:

            assert connection.ping()

        except RedisConnectionError:

            pass

        # A subsequent operation must succeed.

        assert connection.ping()

        new_client_id = connection.client_id()

        assert new_client_id != old_client_id

    finally:

        connection.close()

        observer.close()


# ============================================================
# Test 10: Real Redis socket timeout
# ============================================================


def test_readiness_returns_503_on_redis_timeout(
    client,
    controllable_redis,
    monkeypatch,
):

    timeout_client = create_test_redis_client(
        controllable_redis.url,
        socket_timeout=0.25,
    )

    observer = create_test_redis_client(
        controllable_redis.url
    )

    try:

        assert timeout_client.ping()

        assert observer.ping()

        with monkeypatch.context() as patch:

            patch.setattr(
                client.app.state,
                "redis",
                timeout_client,
            )

            assert client.get(
                "/ready"
            ).status_code == 200

            # Pause actual Redis command processing
            # for 2.5 seconds.

            observer.execute_command(
                "CLIENT",
                "PAUSE",
                2500,
                "ALL",
            )

            # Verify that a real network read
            # timeout occurs.

            with pytest.raises(RedisTimeoutError):

                timeout_client.ping()

            # Liveness remains independent
            # of the Redis timeout.

            assert client.get(
                "/health"
            ).status_code == 200

            # Readiness must report unavailability.

            response = client.get(
                "/ready"
            )

            assert response.status_code == 503

            # This connection has a longer timeout,
            # so it can wait until Redis resumes.

            assert observer.ping()

            assert client.get(
                "/ready"
            ).status_code == 200

    finally:

        timeout_client.close()

        observer.close()
