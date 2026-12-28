import json
import os
import re
import subprocess
import sys
import time

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from playwright.sync_api import Page, expect


PROJECT_ROOT = Path(__file__).resolve().parents[1]

STARTUP_TIMEOUT_SECONDS = 20

BROWSER_TIMEOUT_MS = 20000


# ==================================================
# Test infrastructure
# ==================================================


@contextmanager
def managed_process(
    command: list[str],
    env: dict[str, str],
    log_path: Path,
):

    """Start a subprocess and guarantee its cleanup."""

    with log_path.open(
        "w",
        encoding="utf-8",
    ) as log_file:

        process = subprocess.Popen(
            command,
            cwd=PROJECT_ROOT,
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


def wait_for_api(
    process: subprocess.Popen,
    log_path: Path,
) -> str:

    """Discover the API port and wait for readiness."""

    deadline = (
        time.monotonic()
        + STARTUP_TIMEOUT_SECONDS
    )

    address_pattern = re.compile(
        r"Uvicorn running on "
        r"(http://127\.0\.0\.1:\d+)"
    )

    with httpx.Client(
        timeout=1.0,
        trust_env=False,
    ) as http:

        while time.monotonic() < deadline:

            logs = log_path.read_text(
                encoding="utf-8",
                errors="replace",
            )

            if process.poll() is not None:

                raise RuntimeError(
                    "Test API terminated unexpectedly.\n"
                    f"{logs}"
                )

            match = address_pattern.search(
                logs
            )

            if match:

                base_url = match.group(1)

                try:

                    response = http.get(
                        f"{base_url}/ready"
                    )

                    if (
                        response.status_code == 200
                        and response.json().get("status")
                        == "ready"
                    ):

                        return base_url

                except (
                    httpx.RequestError,
                    ValueError,
                ):

                    pass

            time.sleep(0.1)

    logs = log_path.read_text(
        encoding="utf-8",
        errors="replace",
    )

    raise TimeoutError(
        "Test API did not become ready.\n"
        f"{logs}"
    )


@dataclass
class LiveDashboard:

    base_url: str

    admin_token: str

    http: httpx.Client

    env: dict[str, str]

    tmp_path: Path

    stack: ExitStack

    def start_service(
        self,
        module: str,
    ) -> subprocess.Popen:

        """Launch an additional task queue service."""

        log_name = (
            module.replace(".", "-")
            + f"-{uuid4().hex[:8]}.log"
        )

        log_path = (
            self.tmp_path / log_name
        )

        return self.stack.enter_context(
            managed_process(
                command=[
                    sys.executable,
                    "-m",
                    module,
                ],
                env=self.env,
                log_path=log_path,
            )
        )


@pytest.fixture
def live_dashboard(
    redis_url,
    tmp_path,
):

    """Launch an isolated API server for browser tests."""

    admin_token = uuid4().hex

    env = os.environ.copy()

    env.update(
        {
            "PYTHONUNBUFFERED": "1",

            "DTQ_REDIS_URL": str(redis_url),

            "DTQ_DLQ_ADMIN_TOKEN": admin_token,

            "DTQ_MAX_ATTEMPTS": "3",

            "DTQ_WORKER_POLL_INTERVAL_SECONDS": "0.05",

            "DTQ_HEARTBEAT_INTERVAL_SECONDS": "1",

            "DTQ_HEARTBEAT_TTL_SECONDS": "10",

            "DTQ_REAPER_INTERVAL_SECONDS": "1",

            "DTQ_RETRY_BASE_DELAY_SECONDS": "1",

            "DTQ_RETRY_BACKOFF_MULTIPLIER": "2",

            "DTQ_RETRY_MAX_DELAY_SECONDS": "2",

            "DTQ_SCHEDULER_INTERVAL_SECONDS": "0.1",

            "DTQ_SCHEDULER_BATCH_SIZE": "100",
        }
    )

    api_log_path = (
        tmp_path / "api-server.log"
    )

    with ExitStack() as stack:

        api_process = stack.enter_context(
            managed_process(
                command=[
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "api.main:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    "0",
                    "--log-level",
                    "info",
                ],
                env=env,
                log_path=api_log_path,
            )
        )

        base_url = wait_for_api(
            api_process,
            api_log_path,
        )

        http = stack.enter_context(
            httpx.Client(
                base_url=base_url,
                timeout=5.0,
                trust_env=False,
            )
        )

        yield LiveDashboard(
            base_url=base_url,
            admin_token=admin_token,
            http=http,
            env=env,
            tmp_path=tmp_path,
            stack=stack,
        )


# ==================================================
# Browser test helpers
# ==================================================


def open_dashboard(
    page: Page,
    live_dashboard: LiveDashboard,
):

    page.goto(
        f"{live_dashboard.base_url}/dashboard/"
    )

    expect(
        page.locator("#connection-status")
    ).to_have_text(
        "Available",
        timeout=BROWSER_TIMEOUT_MS,
    )


def metric(
    page: Page,
    container_id: str,
    label: str,
):

    """Locate a metric card by its visible label."""

    card = (
        page.locator(
            f"#{container_id} .metric-card"
        )
        .filter(
            has=page.get_by_text(
                label,
                exact=True,
            )
        )
    )

    return card.locator(
        ".metric-value"
    )


def recent_job_row(
    page: Page,
    job_id: str,
):

    return (
        page.locator(
            "#recent-jobs-table-body tr"
        )
        .filter(
            has_text=job_id
        )
    )


def submit_job_from_dashboard(
    page: Page,
    task_type: str,
    payload,
) -> str:

    """Submit a job through the actual dashboard form."""

    page.locator(
        "#task-type"
    ).select_option(
        task_type
    )

    page.locator(
        "#task-payload"
    ).fill(
        json.dumps(payload)
    )

    with page.expect_response(
        lambda response: (
            response.url.endswith("/jobs")
            and response.request.method == "POST"
        ),
        timeout=BROWSER_TIMEOUT_MS,
    ) as response_info:

        page.locator(
            "#submit-job-button"
        ).click()

    response = response_info.value

    assert response.status == 202

    job_id = response.json()["id"]

    expect(
        page.locator("#submit-job-message")
    ).to_contain_text(
        job_id,
        timeout=BROWSER_TIMEOUT_MS,
    )

    return job_id


def pause_auto_refresh(
    page: Page,
):

    page.locator(
        "#auto-refresh"
    ).uncheck()

    # Wait for a refresh that was already
    # executing to finish.

    expect(
        page.locator("#refresh-button")
    ).to_be_enabled(
        timeout=BROWSER_TIMEOUT_MS,
    )


# ==================================================
# Test 1: Dashboard initialization
# ==================================================


def test_dashboard_initialization(
    page: Page,
    live_dashboard: LiveDashboard,
):

    page_errors = []

    page.on(
        "pageerror",
        lambda error: page_errors.append(
            str(error)
        ),
    )

    open_dashboard(
        page,
        live_dashboard,
    )

    expect(page).to_have_title(
        "Distributed Task Queue | Dashboard"
    )

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text("0")

    expect(
        metric(
            page,
            "worker-metrics",
            "Registered",
        )
    ).to_have_text("0")

    expect(
        metric(
            page,
            "queue-metrics",
            "Ready",
        )
    ).to_have_text("0")

    expect(
        page.locator(
            "#job-status-chart .chart-row"
        )
    ).to_have_count(4)

    expect(
        page.locator(
            "#queue-depth-chart .chart-row"
        )
    ).to_have_count(4)

    expect(
        page.locator(
            "#worker-table-body"
        )
    ).to_contain_text(
        "No registered workers."
    )

    expect(
        page.locator(
            "#recent-jobs-table-body"
        )
    ).to_contain_text(
        "No jobs have been submitted."
    )

    expect(
        page.locator("#auto-refresh")
    ).to_be_checked()

    expect(
        page.locator("#refresh-interval")
    ).to_have_value("5000")

    assert page_errors == []


# ==================================================
# Test 2: Job submission, execution and inspection
# ==================================================


def test_dashboard_job_execution_and_inspection(
    page: Page,
    live_dashboard: LiveDashboard,
):

    live_dashboard.start_service(
        "worker.main"
    )

    open_dashboard(
        page,
        live_dashboard,
    )

    page.locator(
        "#refresh-interval"
    ).select_option("2000")

    expect(
        metric(
            page,
            "worker-metrics",
            "Active",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    job_id = submit_job_from_dashboard(
        page,
        task_type="add",
        payload={
            "a": 10,
            "b": 20,
        },
    )

    row = recent_job_row(
        page,
        job_id,
    )

    expect(
        row.locator(".status-badge")
    ).to_have_text(
        "DONE",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        metric(
            page,
            "job-metrics",
            "Completed",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    # Open inspection by clicking the UUID.

    row.locator(
        "[data-inspect-job]"
    ).click()

    expect(
        page.locator(
            "#inspection-details"
        )
    ).to_be_visible(
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator(
            "#inspection-summary .status-badge"
        )
    ).to_have_text("DONE")

    payload_text = page.locator(
        "#inspection-payload"
    ).inner_text()

    result_text = page.locator(
        "#inspection-result"
    ).inner_text()

    assert json.loads(payload_text) == {
        "a": 10,
        "b": 20,
    }

    assert json.loads(result_text) == 30

    # Filter completed jobs through the UI.

    page.locator(
        "#job-status-filter"
    ).select_option("DONE")

    page.locator(
        "#load-jobs-button"
    ).click()

    expect(
        page.locator(
            "#job-search-table-body"
        )
    ).to_contain_text(
        job_id,
        timeout=BROWSER_TIMEOUT_MS,
    )

    # No jobs should remain pending.

    page.locator(
        "#job-status-filter"
    ).select_option("PENDING")

    page.locator(
        "#load-jobs-button"
    ).click()

    expect(
        page.locator(
            "#job-search-table-body"
        )
    ).to_contain_text(
        "No jobs have been submitted.",
        timeout=BROWSER_TIMEOUT_MS,
    )


# ==================================================
# Test 3: Frontend validation
# ==================================================


def test_dashboard_input_validation(
    page: Page,
    live_dashboard: LiveDashboard,
):

    open_dashboard(
        page,
        live_dashboard,
    )

    submitted_requests = []

    def track_request(request):

        if (
            request.method == "POST"
            and request.url.endswith("/jobs")
        ):

            submitted_requests.append(
                request
            )

    page.on(
        "request",
        track_request,
    )

    page.locator(
        "#task-payload"
    ).fill(
        '{"a": 10, "b": 20,}'
    )

    page.locator(
        "#submit-job-button"
    ).click()

    expect(
        page.locator("#submit-job-message")
    ).to_contain_text(
        "Invalid JSON payload."
    )

    assert submitted_requests == []

    response = live_dashboard.http.get(
        "/jobs"
    )

    assert response.status_code == 200

    assert response.json() == []

    # Invalid UUID must be rejected by the UI.

    page.locator(
        "#inspection-job-id"
    ).fill("12345")

    page.locator(
        "#inspect-job-button"
    ).click()

    expect(
        page.locator("#inspection-message")
    ).to_contain_text(
        "Enter a valid job UUID."
    )

    # Valid but nonexistent UUID.

    page.locator(
        "#inspection-job-id"
    ).fill(
        str(uuid4())
    )

    page.locator(
        "#inspect-job-button"
    ).click()

    expect(
        page.locator("#inspection-message")
    ).to_contain_text(
        "The requested job was not found.",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator("#inspection-details")
    ).to_be_hidden()


# ==================================================
# Test 4: Live worker monitoring
# ==================================================


def test_dashboard_live_worker_monitoring(
    page: Page,
    live_dashboard: LiveDashboard,
):

    live_dashboard.start_service(
        "worker.main"
    )

    open_dashboard(
        page,
        live_dashboard,
    )

    page.locator(
        "#refresh-interval"
    ).select_option("2000")

    expect(
        metric(
            page,
            "worker-metrics",
            "Idle",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    job_id = submit_job_from_dashboard(
        page,
        task_type="sleep",
        payload={
            "seconds": 12,
        },
    )

    expect(
        recent_job_row(
            page,
            job_id,
        ).locator(".status-badge")
    ).to_have_text(
        "RUNNING",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        metric(
            page,
            "worker-metrics",
            "Busy",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        metric(
            page,
            "worker-metrics",
            "Assigned jobs",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    worker_row = page.locator(
        "#worker-table-body tr"
    ).filter(
        has_text=job_id
    )

    expect(
        worker_row
    ).to_contain_text(
        "Busy"
    )

    expect(
        worker_row.locator(".status-badge")
    ).to_have_text(
        "ALIVE"
    )

    expect(
        worker_row.locator("td").nth(3)
    ).to_have_text(
        re.compile(r"\d+\.\d s")
    )

    # Wait for the actual sleep task to finish.

    expect(
        recent_job_row(
            page,
            job_id,
        ).locator(".status-badge")
    ).to_have_text(
        "DONE",
        timeout=30000,
    )

    expect(
        metric(
            page,
            "worker-metrics",
            "Busy",
        )
    ).to_have_text(
        "0",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        metric(
            page,
            "worker-metrics",
            "Idle",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )


# ==================================================
# Test 5: Automatic refresh controls
# ==================================================


def test_dashboard_auto_refresh_controls(
    page: Page,
    live_dashboard: LiveDashboard,
):

    open_dashboard(
        page,
        live_dashboard,
    )

    page.locator(
        "#refresh-interval"
    ).select_option("2000")

    pause_auto_refresh(page)

    monitoring_requests = []

    def track_monitoring_request(request):

        if request.url.endswith(
            "/monitoring/stats"
        ):

            monitoring_requests.append(
                request
            )

    page.on(
        "request",
        track_monitoring_request,
    )

    # Create a job outside the browser.

    response = live_dashboard.http.post(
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

    # Observe for longer than the configured
    # refresh interval. There should be no polling.

    page.wait_for_timeout(2600)

    assert monitoring_requests == []

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text("0")

    # Manual refresh must still work.

    page.locator(
        "#refresh-button"
    ).click()

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator("#refresh-button")
    ).to_be_enabled()

    # Create another job outside the browser.

    response = live_dashboard.http.post(
        "/jobs",
        json={
            "type": "multiply",
            "data": {
                "a": 5,
                "b": 6,
            },
        },
    )

    assert response.status_code == 202

    # Re-enable automatic refresh.

    page.locator(
        "#auto-refresh"
    ).check()

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text(
        "2",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator("#refresh-button")
    ).to_be_enabled()

    # Submit a third job and verify that periodic
    # polling updates the dashboard automatically.

    response = live_dashboard.http.post(
        "/jobs",
        json={
            "type": "echo",
            "data": {
                "message": "Polling test",
            },
        },
    )

    assert response.status_code == 202

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text(
        "3",
        timeout=BROWSER_TIMEOUT_MS,
    )


# ==================================================
# Test 6: DLQ authorization and redrive
# ==================================================


def test_dashboard_dlq_redrive_workflow(
    page: Page,
    live_dashboard: LiveDashboard,
):

    live_dashboard.start_service(
        "scheduler.main"
    )

    live_dashboard.start_service(
        "worker.main"
    )

    open_dashboard(
        page,
        live_dashboard,
    )

    page.locator(
        "#refresh-interval"
    ).select_option("2000")

    job_id = submit_job_from_dashboard(
        page,
        task_type="fail",
        payload={},
    )

    # The real worker and scheduler must
    # exhaust all configured retry attempts.

    expect(
        recent_job_row(
            page,
            job_id,
        ).locator(".status-badge")
    ).to_have_text(
        "FAILED",
        timeout=30000,
    )

    expect(
        recent_job_row(
            page,
            job_id,
        )
    ).to_contain_text("3/3")

    # Verify incorrect administrative credentials.

    page.locator(
        "#dlq-admin-token"
    ).fill("invalid-token")

    page.locator(
        "#load-dlq-button"
    ).click()

    expect(
        page.locator("#dlq-message")
    ).to_contain_text(
        "Access denied.",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator("[data-redrive-job]")
    ).to_have_count(0)

    # Use the randomly generated test token.

    page.locator(
        "#dlq-admin-token"
    ).fill(
        live_dashboard.admin_token
    )

    page.locator(
        "#load-dlq-button"
    ).click()

    failed_row = (
        page.locator(
            "#dlq-table-body tr"
        )
        .filter(
            has_text=job_id
        )
    )

    expect(
        failed_row
    ).to_be_visible(
        timeout=BROWSER_TIMEOUT_MS,
    )

    redrive_button = failed_row.locator(
        "[data-redrive-job]"
    )

    expect(
        redrive_button
    ).to_be_enabled()

    # Reject the confirmation first.

    page.once(
        "dialog",
        lambda dialog: dialog.dismiss(),
    )

    redrive_button.click()

    response = live_dashboard.http.get(
        "/monitoring/stats"
    )

    assert response.status_code == 200

    assert (
        response.json()["redriven_jobs"]
        == 0
    )

    expect(
        failed_row
    ).to_be_visible()

    # Accept the redrive confirmation.

    page.once(
        "dialog",
        lambda dialog: dialog.accept(),
    )

    redrive_button.click()

    expect(
        page.locator("#dlq-message")
    ).to_contain_text(
        "Job redriven successfully.",
        timeout=BROWSER_TIMEOUT_MS,
    )

    new_job_id = page.locator(
        "#inspection-job-id"
    ).input_value()

    assert new_job_id

    assert new_job_id != job_id

    # Verify that the original failure remains.

    original_response = (
        live_dashboard.http.get(
            f"/jobs/{job_id}"
        )
    )

    assert original_response.status_code == 200

    assert (
        original_response.json()["status"]
        == "FAILED"
    )

    # Verify that the replacement job exists.

    new_job_response = (
        live_dashboard.http.get(
            f"/jobs/{new_job_id}"
        )
    )

    assert new_job_response.status_code == 200

    assert (
        new_job_response.json()["id"]
        == new_job_id
    )

    expect(
        failed_row
    ).to_have_count(
        0,
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        metric(
            page,
            "job-metrics",
            "Redriven",
        )
    ).to_have_text(
        "1",
        timeout=BROWSER_TIMEOUT_MS,
    )

    # Clear administrative access.

    page.locator(
        "#lock-dlq-button"
    ).click()

    expect(
        page.locator("#dlq-admin-token")
    ).to_have_value("")

    expect(
        page.locator("[data-redrive-job]")
    ).to_have_count(0)


# ==================================================
# Test 7: Monitoring failure and recovery
# ==================================================


def test_dashboard_monitoring_error_recovery(
    page: Page,
    live_dashboard: LiveDashboard,
):

    response = live_dashboard.http.post(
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

    open_dashboard(
        page,
        live_dashboard,
    )

    pause_auto_refresh(page)

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text("1")

    # Simulate an HTTP 503 from the monitoring API.

    def simulate_monitoring_failure(route):

        route.fulfill(
            status=503,
            content_type="application/json",
            body=json.dumps(
                {
                    "detail": (
                        "Simulated monitoring failure"
                    )
                }
            ),
        )

    page.route(
        "**/monitoring/stats",
        simulate_monitoring_failure,
    )

    page.locator(
        "#refresh-button"
    ).click()

    expect(
        page.locator("#connection-status")
    ).to_have_text(
        "Stale data",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator("#error-message")
    ).to_contain_text(
        "Showing the last successful snapshot."
    )

    # Previously retrieved data must remain visible.

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text("1")

    # Create another job while monitoring is failing.

    response = live_dashboard.http.post(
        "/jobs",
        json={
            "type": "add",
            "data": {
                "a": 30,
                "b": 40,
            },
        },
    )

    assert response.status_code == 202

    # Restore normal API communication.

    page.unroute(
        "**/monitoring/stats",
        simulate_monitoring_failure,
    )

    page.locator(
        "#auto-refresh"
    ).check()

    expect(
        page.locator("#connection-status")
    ).to_have_text(
        "Available",
        timeout=BROWSER_TIMEOUT_MS,
    )

    expect(
        page.locator("#error-message")
    ).to_be_hidden()

    expect(
        metric(
            page,
            "job-metrics",
            "Total jobs",
        )
    ).to_have_text(
        "2",
        timeout=BROWSER_TIMEOUT_MS,
    )