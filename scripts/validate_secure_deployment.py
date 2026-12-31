from __future__ import annotations

import json
import subprocess
import time

from pathlib import Path
from uuid import uuid4


# ==========================================================
# VALIDATION CONFIGURATION
# ==========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

COMPOSE_FILE = PROJECT_ROOT / "compose.secure.yaml"

TEST_PROJECT = f"dtq-secure-test-{uuid4().hex[:12]}"

STARTUP_TIMEOUT = 90

JOB_TIMEOUT = 240

COMMAND_TIMEOUT = 180

POLL_INTERVAL = 0.5


# ==========================================================
# COMMON UTILITIES
# ==========================================================

def require(condition: bool, message: str) -> None:

    if not condition:
        raise AssertionError(message)


def print_section(title: str) -> None:

    print("\n" + "=" * 60)
    print(title)
    print("=" * 60, flush=True)


def passed(message: str) -> None:

    print(f"[PASS] {message}", flush=True)


def run_command(
    command: list[str],
    *,
    check: bool = True,
    timeout: int = COMMAND_TIMEOUT,
) -> subprocess.CompletedProcess[str]:

    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=timeout,
    )

    if check and result.returncode != 0:

        raise RuntimeError(
            f"Command failed with exit code "
            f"{result.returncode}.\n"
            f"{result.stderr.strip()}"
        )

    return result


def compose(
    *arguments: str,
    check: bool = True,
    timeout: int = COMMAND_TIMEOUT,
) -> subprocess.CompletedProcess[str]:

    return run_command(
        [
            "docker",
            "compose",
            "-p",
            TEST_PROJECT,
            "-f",
            str(COMPOSE_FILE),
            *arguments,
        ],
        check=check,
        timeout=timeout,
    )


# ==========================================================
# ISOLATION VALIDATION
# ==========================================================

def validate_test_isolation() -> None:

    print_section("STEP 1: VALIDATE TEST ENVIRONMENT")

    configuration = json.loads(
        compose(
            "config",
            "--format",
            "json",
        ).stdout
    )

    require(
        configuration["name"] == TEST_PROJECT,
        "Unexpected Compose project name.",
    )

    for resource_type in ("volumes", "networks"):

        for resource in configuration.get(
            resource_type,
            {},
        ).values():

            require(
                not resource.get("external", False),
                f"External {resource_type} are not allowed.",
            )

            require(
                resource.get("name", "").startswith(
                    f"{TEST_PROJECT}_"
                ),
                f"Non-isolated {resource_type} detected.",
            )

    for service_name, service in configuration[
        "services"
    ].items():

        require(
            not service.get("container_name"),
            f"Fixed container name detected: {service_name}",
        )

    passed("Unique Compose project verified")

    passed("Isolated networks and volumes verified")

    passed("No fixed container names detected")


# ==========================================================
# DEPLOYMENT MANAGEMENT
# ==========================================================

def start_deployment() -> None:

    compose(
        "up",
        "-d",
        "--no-build",
        "--scale",
        "worker=1",
        "--wait",
        "--wait-timeout",
        str(STARTUP_TIMEOUT),
    )


def get_container_id(service: str) -> str:

    result = compose(
        "ps",
        "--status",
        "running",
        "-q",
        service,
    )

    container_ids = result.stdout.strip().splitlines()

    require(
        len(container_ids) == 1,
        f"Expected exactly one running {service} container.",
    )

    return container_ids[0]


def inspect_container(
    container_id: str,
) -> dict:

    result = run_command(
        [
            "docker",
            "inspect",
            container_id,
        ]
    )

    return json.loads(result.stdout)[0]


# ==========================================================
# REDIS UTILITIES
# ==========================================================

def redis_command(
    *arguments: str,
    authenticated: bool = True,
) -> str:

    if authenticated:

        result = compose(
            "exec",
            "-T",
            "redis",
            "sh",
            "-c",
            (
                'REDISCLI_AUTH="$(cat '
                '/run/secrets/redis_password)" '
                'exec redis-cli --user dtq "$@"'
            ),
            "sh",
            *arguments,
            check=False,
        )

    else:

        result = compose(
            "exec",
            "-T",
            "redis",
            "redis-cli",
            *arguments,
            check=False,
        )

    return (
        result.stdout + result.stderr
    ).strip()


# ==========================================================
# API UTILITIES
# ==========================================================

_HTTP_CLIENT_CODE = r"""
import json
import sys
import urllib.error
import urllib.request

from pathlib import Path

request_data = json.loads(sys.argv[1])

headers = {}

body = request_data.get("body")

if body is not None:

    body = json.dumps(body).encode("utf-8")

    headers["Content-Type"] = "application/json"

auth_mode = request_data["auth"]

if auth_mode == "valid":

    headers["X-DTQ-Admin-Token"] = Path(
        "/run/secrets/dlq_admin_token"
    ).read_text(encoding="utf-8").strip()

elif auth_mode == "invalid":

    headers["X-DTQ-Admin-Token"] = "invalid-test-token"

request = urllib.request.Request(
    url=(
        "http://127.0.0.1:8000"
        + request_data["path"]
    ),
    data=body,
    headers=headers,
    method=request_data["method"],
)

try:

    with urllib.request.urlopen(
        request,
        timeout=25,
    ) as response:

        status = response.status

        content_type = response.headers.get(
            "Content-Type",
            "",
        )

        raw_body = response.read().decode("utf-8")

except urllib.error.HTTPError as error:

    status = error.code

    content_type = error.headers.get(
        "Content-Type",
        "",
    )

    raw_body = error.read().decode("utf-8")

try:

    response_body = json.loads(raw_body)

except json.JSONDecodeError:

    response_body = raw_body

print(
    json.dumps(
        {
            "status": status,
            "content_type": content_type,
            "body": response_body,
        }
    )
)
"""


def api_request(
    method: str,
    path: str,
    *,
    body: dict | None = None,
    auth: str = "none",
) -> dict:

    request_data = {
        "method": method,
        "path": path,
        "body": body,
        "auth": auth,
    }

    result = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        _HTTP_CLIENT_CODE,
        json.dumps(request_data),
        timeout=50,
    )

    return json.loads(result.stdout)


def expect_status(
    response: dict,
    expected_status: int,
) -> None:

    require(
        response["status"] == expected_status,
        (
            f"Expected HTTP {expected_status}, "
            f"received HTTP {response['status']}."
        ),
    )


def submit_job(
    task_type: str,
    data: dict,
) -> str:

    response = api_request(
        "POST",
        "/jobs",
        body={
            "type": task_type,
            "data": data,
        },
    )

    expect_status(response, 202)

    job = response["body"]

    job_id = job.get("id") or job.get("job_id")

    require(
        bool(job_id),
        "Job submission did not return a job ID.",
    )

    return str(job_id)


def get_job(job_id: str) -> dict:

    response = api_request(
        "GET",
        f"/jobs/{job_id}",
    )

    expect_status(response, 200)

    return response["body"]


def wait_for_job(
    job_id: str,
    expected_status: str,
    *,
    attempts: int | None = None,
) -> dict:

    deadline = time.monotonic() + JOB_TIMEOUT

    last_job: dict = {}

    while time.monotonic() < deadline:

        last_job = get_job(job_id)

        status_matches = (
            last_job["status"] == expected_status
        )

        attempts_match = (
            attempts is None
            or last_job["attempts"] == attempts
        )

        if status_matches and attempts_match:

            return last_job

        if last_job["status"] in ("DONE", "FAILED"):

            raise AssertionError(
                f"Job {job_id} reached unexpected "
                f"terminal status: {last_job['status']}."
            )

        time.sleep(POLL_INTERVAL)

    raise TimeoutError(
        f"Job {job_id} did not reach {expected_status}. "
        f"Last status: {last_job.get('status')}. "
        f"Last attempts: {last_job.get('attempts')}."
    )


# ==========================================================
# SECURITY VALIDATION
# ==========================================================

def validate_redis_security() -> None:

    print_section("STEP 3: REDIS SECURITY")

    response = redis_command(
        "PING",
        authenticated=False,
    )

    require(
        "NOAUTH" in response,
        "Unauthenticated Redis access was not rejected.",
    )

    passed("Unauthenticated Redis access rejected")

    require(
        redis_command("PING") == "PONG",
        "Authenticated Redis access failed.",
    )

    passed("Authenticated Redis access verified")

    response = redis_command(
        "CONFIG",
        "GET",
        "maxmemory",
    )

    require(
        "NOPERM" in response,
        "Redis ACL allowed CONFIG access.",
    )

    passed("Administrative Redis command rejected")

    response = redis_command(
        "GET",
        "unrelated:test-key",
    )

    require(
        "NOPERM" in response,
        "Redis ACL allowed access outside dtq namespace.",
    )

    passed("Redis key namespace restriction verified")


def validate_container_security() -> None:

    print_section("STEP 4: CONTAINER SECURITY")

    application_services = (
        "api",
        "worker",
        "scheduler",
        "reaper",
    )

    for service in application_services:

        container_id = get_container_id(service)

        details = inspect_container(container_id)

        host_configuration = details["HostConfig"]

        configured_user = details["Config"]["User"]

        require(
            configured_user == "10001:10001",
            f"{service}: unexpected container user.",
        )

        require(
            host_configuration["ReadonlyRootfs"],
            f"{service}: root filesystem is writable.",
        )

        capabilities = (
            host_configuration.get("CapDrop") or []
        )

        require(
            "ALL" in capabilities,
            f"{service}: capabilities were not dropped.",
        )

        security_options = (
            host_configuration.get("SecurityOpt") or []
        )

        require(
            any(
                option.startswith("no-new-privileges")
                for option in security_options
            ),
            f"{service}: privilege escalation not restricted.",
        )

        require(
            host_configuration.get("Memory", 0) > 0,
            f"{service}: memory limit not configured.",
        )

        require(
            host_configuration.get("PidsLimit", 0) > 0,
            f"{service}: PID limit not configured.",
        )

        result = compose(
            "exec",
            "-T",
            service,
            "id",
            "-u",
        )

        require(
            result.stdout.strip() == "10001",
            f"{service}: process is not running as expected.",
        )

        passed(
            f"{service}: non-root, read-only, "
            f"capability and resource restrictions verified"
        )

    redis_details = inspect_container(
        get_container_id("redis")
    )

    redis_ports = redis_details[
        "HostConfig"
    ].get("PortBindings")

    require(
        not redis_ports,
        "Redis port is exposed to the host.",
    )

    passed("Redis is not directly exposed to the host")

    api_details = inspect_container(
        get_container_id("api")
    )

    api_ports = api_details[
        "HostConfig"
    ]["PortBindings"]

    bindings = api_ports.get("8000/tcp") or []

    require(
        bool(bindings),
        "API host port binding is missing.",
    )

    require(
        all(
            binding["HostIp"] == "127.0.0.1"
            for binding in bindings
        ),
        "API is not restricted to loopback.",
    )

    passed("API is restricted to host loopback")

    result = compose(
        "exec",
        "-T",
        "api",
        "touch",
        "/app/security-test.txt",
        check=False,
    )

    require(
        result.returncode != 0,
        "Write to application filesystem succeeded.",
    )

    passed("Application filesystem write rejected")

    compose(
        "exec",
        "-T",
        "api",
        "test",
        "-r",
        "/run/secrets/dlq_admin_token",
    )

    for service in (
        "worker",
        "scheduler",
        "reaper",
    ):

        compose(
            "exec",
            "-T",
            service,
            "test",
            "!",
            "-e",
            "/run/secrets/dlq_admin_token",
        )

    passed("DLQ administration secret isolation verified")


# ==========================================================
# API AND TASK VALIDATION
# ==========================================================

def validate_api() -> None:

    print_section("STEP 5: API AND DASHBOARD")

    for endpoint in (
        "/health",
        "/ready",
        "/stats",
        "/monitoring/stats",
        "/monitoring/workers",
        "/monitoring/jobs",
    ):

        response = api_request(
            "GET",
            endpoint,
        )

        expect_status(response, 200)

        passed(f"{endpoint}: HTTP 200")

    response = api_request(
        "GET",
        "/dashboard/",
    )

    expect_status(response, 200)

    require(
        "text/html" in response["content_type"],
        "Dashboard did not return HTML.",
    )

    passed("Dashboard HTML successfully served")


def validate_successful_job() -> str:

    print_section("STEP 6: SUCCESSFUL TASK EXECUTION")

    job_id = submit_job(
        "sleep",
        {"seconds": 1},
    )

    completed_job = wait_for_job(
        job_id,
        "DONE",
        attempts=1,
    )

    require(
        completed_job["result"] == {
            "slept_seconds": 1.0
        },
        "Unexpected successful task result.",
    )

    passed("Job submitted successfully")

    passed("Job executed exactly once in this test")

    passed("Result matches expected output")

    return job_id


def validate_failed_job() -> str:

    print_section("STEP 7: RETRY EXHAUSTION")

    job_id = submit_job(
        "fail",
        {},
    )

    failed_job = wait_for_job(
        job_id,
        "FAILED",
    )

    require(
        failed_job["attempts"] >= 2,
        "Failed job was not retried.",
    )

    max_attempts = failed_job.get("max_attempts")

    if max_attempts is not None:

        require(
            failed_job["attempts"] == max_attempts,
            "Retry limit was not exhausted correctly.",
        )

    passed("Automatic retries verified")

    passed(
        f"Job reached FAILED after "
        f"{failed_job['attempts']} attempts"
    )

    return job_id


# ==========================================================
# DEAD-LETTER QUEUE VALIDATION
# ==========================================================

def validate_dlq(
    failed_job_id: str,
) -> str:

    print_section("STEP 8: DEAD-LETTER QUEUE")

    response = api_request(
        "GET",
        "/dlq",
    )

    expect_status(response, 403)

    passed("Missing administration token rejected")

    response = api_request(
        "GET",
        "/dlq",
        auth="invalid",
    )

    expect_status(response, 403)

    passed("Invalid administration token rejected")

    response = api_request(
        "GET",
        "/dlq",
        auth="valid",
    )

    expect_status(response, 200)

    passed("Authenticated DLQ access verified")

    response = api_request(
        "POST",
        f"/dlq/{failed_job_id}/redrive",
        auth="valid",
    )

    expect_status(response, 202)

    redriven_job_id = str(
        response["body"]["job_id"]
    )

    require(
        redriven_job_id != failed_job_id,
        "Redrive reused the original job ID.",
    )

    passed("DLQ redrive created a new job")

    redriven_job = wait_for_job(
        redriven_job_id,
        "FAILED",
    )

    require(
        redriven_job["attempts"] >= 2,
        "Redriven job was not retried.",
    )

    original_job = get_job(failed_job_id)

    require(
        original_job["status"] == "FAILED",
        "Redrive modified original job status.",
    )

    passed("Redriven job executed with its own retry lifecycle")

    passed("Original failed job preserved")

    return redriven_job_id


# ==========================================================
# WORKER CRASH RECOVERY
# ==========================================================

def validate_worker_crash_recovery() -> str:

    print_section("STEP 9: WORKER CRASH RECOVERY")

    job_id = submit_job(
        "sleep",
        {"seconds": 10},
    )

    running_job = wait_for_job(
        job_id,
        "RUNNING",
        attempts=1,
    )

    ownership_code = """
import json
import sys

from pathlib import Path
from redis import Redis
from common.constants import job_key

redis_url = Path(
    "/run/secrets/redis_url"
).read_text(encoding="utf-8").strip()

client = Redis.from_url(
    redis_url,
    decode_responses=True,
)

try:

    record = client.hgetall(
        job_key(sys.argv[1])
    )

    print(
        json.dumps(
            {
                "status": record.get("status"),
                "has_worker_id": bool(
                    record.get("worker_id")
                ),
                "has_claim_token": bool(
                    record.get("claim_token")
                ),
            }
        )
    )

finally:

    client.close()
"""

    ownership_response = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        ownership_code,
        job_id,
    )

    ownership = json.loads(
        ownership_response.stdout
    )

    require(
        ownership["status"] == "RUNNING",
        "Redis job status is not RUNNING.",
    )

    require(
        ownership["has_worker_id"],
        "Running job has no worker ownership in Redis.",
    )

    require(
        ownership["has_claim_token"],
        "Running job has no claim token in Redis.",
    )

    passed("Job claimed by worker with valid ownership")

    worker_container = get_container_id(
        "worker"
    )

    details = inspect_container(
        worker_container
    )

    labels = details["Config"]["Labels"]

    require(
        labels.get(
            "com.docker.compose.project"
        ) == TEST_PROJECT,
        "Refusing to terminate non-test container.",
    )

    require(
        labels.get(
            "com.docker.compose.service"
        ) == "worker",
        "Refusing to terminate non-worker container.",
    )

    run_command(
        [
            "docker",
            "update",
            "--restart=no",
            worker_container,
        ]
    )

    run_command(
        [
            "docker",
            "kill",
            "--signal=SIGKILL",
            worker_container,
        ]
    )

    require(
        not inspect_container(
            worker_container
        )["State"]["Running"],
        "Worker is still running after termination.",
    )

    passed("Worker forcibly terminated")

    wait_for_job(
        job_id,
        "PENDING",
        attempts=1,
    )

    passed("Reaper recovered the interrupted job")

    compose(
        "up",
        "-d",
        "--no-deps",
        "--no-build",
        "--force-recreate",
        "worker",
    )

    completed_job = wait_for_job(
        job_id,
        "DONE",
        attempts=2,
    )

    require(
        completed_job["result"] == {
            "slept_seconds": 10.0
        },
        "Recovered task returned an unexpected result.",
    )

    passed("Replacement worker completed the recovered job")

    passed("Job attempt count verified: 2")

    return job_id


# ==========================================================
# PERSISTENCE AND AVAILABILITY
# ==========================================================

def inspect_persisted_jobs(
    job_ids: list[str],
    stage: str,
) -> None:

    diagnostic_code = """
import json
import sys

from pathlib import Path
from redis import Redis
from common.constants import job_key

redis_url = Path(
    "/run/secrets/redis_url"
).read_text(encoding="utf-8").strip()

client = Redis.from_url(
    redis_url,
    decode_responses=True,
)

try:

    job_ids = json.loads(sys.argv[1])

    diagnostics = []

    for job_id in job_ids:

        key = job_key(job_id)

        diagnostics.append(
            {
                "job_id": job_id,
                "redis_key": key,
                "exists": bool(client.exists(key)),
                "type": client.type(key),
                "ttl": client.ttl(key),
                "status": client.hget(key, "status"),
                "attempts": client.hget(key, "attempts"),
            }
        )

    print(
        json.dumps(
            diagnostics,
            indent=4,
        )
    )

finally:

    client.close()
"""

    response = compose(
        "exec",
        "-T",
        "api",
        "python",
        "-c",
        diagnostic_code,
        json.dumps(job_ids),
    )

    print(f"\nRedis job diagnostics: {stage}")

    print(response.stdout)

def validate_persistence(
    job_ids: list[str],
) -> None:

    print_section("STEP 10: REDIS AVAILABILITY AND PERSISTENCE")

    saved_jobs = {
        job_id: get_job(job_id)
        for job_id in job_ids
    }

    inspect_persisted_jobs(
        job_ids,
        "BEFORE REDIS SHUTDOWN",
    )

    compose(
        "stop",
        "redis",
    )

    response = api_request(
        "GET",
        "/health",
    )

    expect_status(response, 200)

    passed("API process remains alive during Redis outage")

    response = api_request(
        "GET",
        "/ready",
    )

    expect_status(response, 503)

    passed("API readiness correctly reports Redis outage")

    # IMPORTANT:
    # Stop/remove containers without removing the volume.

    compose("down")

    start_deployment()

    redis_startup_logs = compose(
        "logs",
        "--no-color",
        "redis",
    ).stdout

    require(
        "AOF-loading-client" not in redis_startup_logs,
        "Redis reported an error during AOF recovery.",
    )

    passed("Redis AOF recovery completed without replay errors")

    print("\nRedis mounts after recreation:")

    print(
        json.dumps(
            inspect_container(
                get_container_id("redis")
            )["Mounts"],
            indent=4,
        )
    )

    print("\nRedis persistence files after recreation:")

    print(
        compose(
            "exec",
            "-T",
            "redis",
            "ls",
            "-lR",
            "/data",
        ).stdout
    )

    print("\nRedis startup logs:")

    print(
        compose(
            "logs",
            "--no-color",
            "--tail",
            "50",
            "redis",
        ).stdout
    )

    response = api_request(
        "GET",
        "/ready",
    )

    expect_status(response, 200)

    passed("API readiness restored after recreation")

    inspect_persisted_jobs(
        job_ids,
        "AFTER CONTAINER RECREATION",
    )

    print("\nQueue statistics after recreation:")

    print(
        json.dumps(
            api_request(
                "GET",
                "/stats",
            )["body"],
            indent=4,
        )
    )

    print("\nRedis startup logs:")

    print(
        compose(
            "logs",
            "--no-color",
            "--tail",
            "30",
            "redis",
        ).stdout
    )

    for job_id, previous_job in saved_jobs.items():

        restored_job = get_job(job_id)

        for field in (
            "status",
            "attempts",
            "result",
        ):

            require(
                restored_job.get(field)
                == previous_job.get(field),
                (
                    f"Persisted job {job_id} "
                    f"changed field {field}."
                ),
            )

    passed(
        f"All {len(job_ids)} job records survived "
        f"container recreation"
    )


# ==========================================================
# FINAL CONSISTENCY VALIDATION
# ==========================================================

def validate_final_state() -> None:

    print_section("STEP 11: FINAL QUEUE CONSISTENCY")

    response = api_request(
        "GET",
        "/stats",
    )

    expect_status(response, 200)

    stats = response["body"]

    require(
        stats["pending"] == 0,
        "Pending jobs remain after validation.",
    )

    require(
        stats["running"] == 0,
        "Running jobs remain after validation.",
    )

    require(
        stats["done"] == 2,
        "Unexpected number of completed jobs.",
    )

    require(
        stats["failed"] == 2,
        "Unexpected number of failed jobs.",
    )

    require(
        stats["total"] == 4,
        "Unexpected total job count.",
    )

    print(
        json.dumps(
            stats,
            indent=4,
        )
    )

    passed("Final job counts are consistent")

    passed("No pending or running jobs remain")


# ==========================================================
# SCRIPT ENTRY POINT
# ==========================================================

def main() -> int:

    print_section(
        "DISTRIBUTED TASK QUEUE - SECURE DEPLOYMENT VALIDATION"
    )

    print(f"Test project: {TEST_PROJECT}")

    cleanup_allowed = False

    success = False

    cleanup_success = False

    try:

        validate_test_isolation()

        cleanup_allowed = True

        print_section(
            "STEP 2: BUILD AND START HARDENED DEPLOYMENT"
        )

        compose(
            "build",
            "api",
            timeout=600,
        )

        start_deployment()

        passed("Hardened deployment started successfully")

        validate_redis_security()

        validate_container_security()

        validate_api()

        successful_job_id = (
            validate_successful_job()
        )

        failed_job_id = (
            validate_failed_job()
        )

        redriven_job_id = validate_dlq(
            failed_job_id
        )

        recovered_job_id = (
            validate_worker_crash_recovery()
        )

        validate_persistence(
            [
                successful_job_id,
                failed_job_id,
                redriven_job_id,
                recovered_job_id,
            ]
        )

        validate_final_state()

        success = True

    except Exception as error:

        print_section("DEPLOYMENT VALIDATION FAILED")

        print(
            f"{type(error).__name__}: {error}"
        )

    finally:

        print_section(
            "STEP 12: TEST ENVIRONMENT CLEANUP"
        )

        if cleanup_allowed:

            # This deletes ONLY the isolated test project's
            # containers, networks and temporary volumes.

            cleanup = compose(
                "down",
                "--volumes",
                "--remove-orphans",
                check=False,
            )

            cleanup_success = (
                cleanup.returncode == 0
            )

            if cleanup_success:

                passed(
                    "Temporary test environment removed"
                )

            else:

                print(
                    "[FAIL] Test environment cleanup failed."
                )

                print(cleanup.stderr)

        else:

            print(
                "Cleanup skipped because test isolation "
                "was not verified."
            )

    if success and cleanup_success:

        print_section(
            "SECURE DEPLOYMENT VALIDATION PASSED"
        )

        return 0

    print_section(
        "SECURE DEPLOYMENT VALIDATION FAILED"
    )

    return 1


if __name__ == "__main__":

    raise SystemExit(main())