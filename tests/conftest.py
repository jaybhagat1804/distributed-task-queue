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

@pytest.fixture
def assert_queue_invariants(redis_db):

    """Verify Redis queue and job-record consistency."""

    from common.constants import (
        KEY_PREFIX,
        PENDING_QUEUE_KEY,
        PROCESSING_QUEUE_KEY,
        DELAYED_QUEUE_KEY,
        DEAD_LETTER_QUEUE_KEY,
        REDRIVEN_JOBS_KEY,
        JOBS_INDEX_KEY,
        REGISTERED_WORKERS_KEY,
        JobStatus,
        job_key,
    )

    from common.queue import TaskQueue

    queue = TaskQueue(redis_db)

    def check():

        # ==========================================
        # 1. Retrieve Redis data structures
        # ==========================================

        indexed_ids = set(
            redis_db.smembers(
                JOBS_INDEX_KEY
            )
        )

        ready_ids = redis_db.lrange(
            PENDING_QUEUE_KEY,
            0,
            -1,
        )

        processing_ids = redis_db.lrange(
            PROCESSING_QUEUE_KEY,
            0,
            -1,
        )

        delayed_ids = set(
            redis_db.zrange(
                DELAYED_QUEUE_KEY,
                0,
                -1,
            )
        )

        dead_letter_ids = set(
            redis_db.smembers(
                DEAD_LETTER_QUEUE_KEY
            )
        )

        redriven_jobs = redis_db.hgetall(
            REDRIVEN_JOBS_KEY
        )

        registered_workers = set(
            redis_db.smembers(
                REGISTERED_WORKERS_KEY
            )
        )

        ready_set = set(ready_ids)

        processing_set = set(
            processing_ids
        )

        # ==========================================
        # 2. Detect duplicate queue entries
        # ==========================================

        assert len(ready_ids) == len(
            ready_set
        ), "Duplicate entries in ready queue."

        assert len(processing_ids) == len(
            processing_set
        ), "Duplicate entries in processing queue."

        # ==========================================
        # 3. Verify exclusive queue membership
        # ==========================================

        memberships = [
            ready_set,
            processing_set,
            delayed_ids,
            dead_letter_ids,
        ]

        all_queued_ids = set().union(
            *memberships
        )

        total_queue_entries = sum(
            len(membership)
            for membership in memberships
        )

        assert total_queue_entries == len(
            all_queued_ids
        ), "A job exists in multiple queues."

        assert all_queued_ids <= indexed_ids, (
            "A queue contains an unindexed job."
        )

        # ==========================================
        # 4. Verify index-to-record consistency
        # ==========================================

        expected_record_keys = {
            job_key(job_id)
            for job_id in indexed_ids
        }

        actual_record_keys = set(
            redis_db.scan_iter(
                match=f"{KEY_PREFIX}:job:*"
            )
        )

        assert (
            actual_record_keys
            == expected_record_keys
        ), (
            "Job index and Redis job records differ. "
            f"Missing records: "
            f"{expected_record_keys - actual_record_keys}. "
            f"Unindexed records: "
            f"{actual_record_keys - expected_record_keys}."
        )

        # ==========================================
        # 5. Verify each individual job
        # ==========================================

        jobs = {}

        expected_counts = {
            "pending": 0,
            "running": 0,
            "done": 0,
            "failed": 0,
            "total": len(indexed_ids),
        }

        failed_ids = set()

        for job_id in indexed_ids:

            job = queue.get_job(
                job_id
            )

            assert job is not None, (
                f"Missing job record: {job_id}"
            )

            assert str(job.id) == job_id

            jobs[job_id] = job

            assert (
                0 <= job.attempts
                <= job.max_attempts
            ), (
                f"Invalid retry attempts for {job_id}."
            )

            if job.status == JobStatus.PENDING:

                expected_counts["pending"] += 1

                assert (
                    (job_id in ready_set)
                    != (job_id in delayed_ids)
                ), (
                    f"Pending job {job_id} must belong "
                    "to exactly one waiting queue."
                )

                assert job.worker_id is None

                assert job.claim_token is None

                assert job.attempts < job.max_attempts

                assert job.started_at is None

                assert job.completed_at is None

            elif job.status == JobStatus.RUNNING:

                expected_counts["running"] += 1

                assert job_id in processing_set

                assert job.worker_id is not None

                assert job.claim_token is not None

                assert str(job.worker_id) in (
                    registered_workers
                )

                assert job.attempts >= 1

                assert job.started_at is not None

                assert job.completed_at is None

            elif job.status == JobStatus.DONE:

                expected_counts["done"] += 1

                assert job_id not in all_queued_ids

                assert job.worker_id is None

                assert job.claim_token is None

                assert job.completed_at is not None

                assert job.error is None

            elif job.status == JobStatus.FAILED:

                expected_counts["failed"] += 1

                failed_ids.add(job_id)

                assert job_id not in ready_set

                assert job_id not in processing_set

                assert job_id not in delayed_ids

                assert job.worker_id is None

                assert job.claim_token is None

                assert job.attempts == job.max_attempts

                assert job.completed_at is not None

                assert job.error is not None

            else:

                pytest.fail(
                    f"Unknown job status: {job.status}"
                )

        # ==========================================
        # 6. Verify dead-letter consistency
        # ==========================================

        redriven_source_ids = set(
            redriven_jobs.keys()
        )

        replacement_ids = set(
            redriven_jobs.values()
        )

        assert redriven_source_ids <= failed_ids

        assert replacement_ids <= indexed_ids

        assert len(replacement_ids) == len(
            redriven_jobs
        )

        assert dead_letter_ids == (
            failed_ids - redriven_source_ids
        ), "Dead-letter membership is inconsistent."

        # ==========================================
        # 7. Verify redrive mappings
        # ==========================================

        for source_id, replacement_id in (
            redriven_jobs.items()
        ):

            assert source_id != replacement_id

            source = jobs[source_id]

            replacement = jobs[replacement_id]

            assert source.status == JobStatus.FAILED

            assert source.type == replacement.type

            assert source.data == replacement.data

            assert (
                source.max_attempts
                == replacement.max_attempts
            )

            assert (
                replacement.created_at
                >= source.created_at
            )

        # ==========================================
        # 8. Cross-check statistics
        # ==========================================

        actual_counts = queue.get_stats()

        assert actual_counts == expected_counts, (
            "Job statistics do not match Redis job records."
        )

        return jobs

    return check