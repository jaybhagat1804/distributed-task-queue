import shutil
import socket
import subprocess
import time

import pytest
from fastapi.testclient import TestClient

from redis import Redis
from redis.exceptions import RedisError

from api.main import app

from common.config import get_settings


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