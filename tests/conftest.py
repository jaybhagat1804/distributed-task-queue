import shutil
import socket
import subprocess
import time
import os
import sys

from pathlib import Path
import pytest

import pytest
from fastapi.testclient import TestClient

from redis import Redis
from redis.exceptions import RedisError

from api.main import app

from common.config import get_settings
from contextlib import contextmanager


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

        deadline = time.monotonic() + 10

        while time.monotonic() < deadline:

            if process.poll() is not None:

                pytest.fail(
                    "Temporary Redis process exited unexpectedly.\n"
                    + log_path.read_text()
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

            pytest.fail(
                "Temporary Redis server did not start."
            )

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

    monkeypatch.setenv(
        "DTQ_REDIS_URL",
        redis_url,
    )

    monkeypatch.setenv(
        "DTQ_MAX_ATTEMPTS",
        "3",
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


# --------------------------------------------------
# Direct Redis Access Fixture
# --------------------------------------------------

@pytest.fixture
def redis_db(redis_url):

    redis_client = Redis.from_url(
        redis_url,
        decode_responses=True,
    )

    try:

        yield redis_client

    finally:

        redis_client.close()

@pytest.fixture
def scheduler_process(
    redis_url,
    tmp_path,
    monkeypatch,
):

    project_root = (
        Path(__file__).resolve().parents[1]
    )

    # Override retry timings only for these tests.

    monkeypatch.setenv(
        "DTQ_RETRY_BASE_DELAY_SECONDS",
        "1",
    )

    monkeypatch.setenv(
        "DTQ_RETRY_BACKOFF_MULTIPLIER",
        "2",
    )

    monkeypatch.setenv(
        "DTQ_RETRY_MAX_DELAY_SECONDS",
        "60",
    )

    env = os.environ.copy()

    env.update({
        "DTQ_REDIS_URL": redis_url,
        "DTQ_SCHEDULER_INTERVAL_SECONDS": "0.1",
        "DTQ_SCHEDULER_BATCH_SIZE": "100",
        "PYTHONUNBUFFERED": "1",
    })

    log_path = tmp_path / "scheduler.log"

    with log_path.open(
        "w",
        encoding="utf-8",
    ) as log_file:

        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "scheduler.main",
            ],
            cwd=project_root,
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    try:

        deadline = time.monotonic() + 15

        while True:

            logs = log_path.read_text(
                encoding="utf-8",
                errors="replace",
            )

            if process.poll() is not None:

                pytest.fail(
                    "Scheduler exited unexpectedly.\n"
                    + logs
                )

            if "Scheduler service started." in logs:

                break

            if time.monotonic() >= deadline:

                pytest.fail(
                    "Scheduler startup timed out.\n"
                    + logs
                )

            time.sleep(0.05)

        yield process

    finally:

        if process.poll() is None:

            process.terminate()

            try:

                process.wait(timeout=5)

            except subprocess.TimeoutExpired:

                process.kill()

                process.wait(timeout=5)

def pytest_configure(config):

    config.addinivalue_line(
        "markers",
        "browser: browser-based end-to-end tests",
    )

@pytest.fixture
def managed_service_process():

    """Provide safely managed subprocesses for tests."""

    @contextmanager
    def launch(
        command: list[str],
        env: dict[str, str],
        log_path: Path,
    ):

        project_root = (
            Path(__file__)
            .resolve()
            .parents[1]
        )

        log_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        with log_path.open(
            "w",
            encoding="utf-8",
        ) as log_file:

            process = subprocess.Popen(
                command,
                cwd=project_root,
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )

            try:

                yield process

            finally:

                if process.poll() is None:

                    process.terminate()

                    try:

                        process.wait(
                            timeout=10
                        )

                    except subprocess.TimeoutExpired:

                        process.kill()

                        process.wait(
                            timeout=5
                        )

    return launch