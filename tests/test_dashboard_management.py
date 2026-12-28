from uuid import uuid4

from common.constants import JobStatus
from common.models import Job
from common.queue import TaskQueue
from common.worker_registry import WorkerRegistry


def test_dashboard_management_components(
    client,
):

    response = client.get(
        "/dashboard/"
    )

    assert response.status_code == 200

    required_elements = [
        "job-submit-form",
        "task-type",
        "task-payload",
        "submit-job-button",
        "job-filter-form",
        "job-status-filter",
        "job-search-table-body",
        "job-inspection-form",
        "inspection-job-id",
        "inspection-summary",
        "inspection-payload",
        "inspection-result",
        "dlq-access-form",
        "dlq-admin-token",
        "load-dlq-button",
        "lock-dlq-button",
        "dlq-table-body",
    ]

    for element_id in required_elements:

        assert (
            f'id="{element_id}"'
            in response.text
        )

    assert 'type="password"' in response.text


def test_dashboard_management_javascript(
    client,
):

    response = client.get(
        "/dashboard/js/management.js"
    )

    assert response.status_code == 200

    assert "javascript" in response.headers[
        "content-type"
    ]

    required_functions = [
        "handleJobSubmission",
        "handleJobFiltering",
        "inspectJob",
        "handleLoadDlq",
        "handleRedrive",
        "clearDlqAccess",
        "initializeManagement",
    ]

    for function_name in required_functions:

        assert function_name in response.text

    api_response = client.get(
        "/dashboard/js/api.js"
    )

    assert api_response.status_code == 200

    assert (
        "X-DTQ-Admin-Token"
        in api_response.text
    )

    app_response = client.get(
        "/dashboard/js/app.js"
    )

    assert app_response.status_code == 200

    assert (
        "initializeManagement"
        in app_response.text
    )


def test_dashboard_job_management_workflow(
    client,
):

    submit_response = client.post(
        "/jobs",
        json={
            "type": "add",
            "data": {
                "a": 10,
                "b": 20,
            },
        },
    )

    assert submit_response.status_code == 202

    submitted_job = submit_response.json()

    job_id = submitted_job["id"]

    assert submitted_job["status"] == "PENDING"

    inspect_response = client.get(
        f"/jobs/{job_id}"
    )

    assert inspect_response.status_code == 200

    inspected_job = inspect_response.json()

    assert inspected_job["id"] == job_id

    assert inspected_job["data"] == {
        "a": 10,
        "b": 20,
    }

    pending_response = client.get(
        "/jobs",
        params={
            "status": "PENDING",
        },
    )

    assert pending_response.status_code == 200

    pending_ids = [
        job["id"]
        for job in pending_response.json()
    ]

    assert job_id in pending_ids

    completed_response = client.get(
        "/jobs",
        params={
            "status": "DONE",
        },
    )

    assert completed_response.status_code == 200

    assert completed_response.json() == []

    monitoring_response = client.get(
        "/monitoring/jobs"
    )

    assert monitoring_response.status_code == 200

    monitoring_ids = [
        job["id"]
        for job in monitoring_response.json()
    ]

    assert job_id in monitoring_ids


def test_dashboard_dlq_management_workflow(
    redis_db,
    monkeypatch,
    request,
):

    admin_token = uuid4().hex

    monkeypatch.setenv(
        "DTQ_DLQ_ADMIN_TOKEN",
        admin_token,
    )

    # Initialize the API client only after
    # configuring the test admin token.

    client = request.getfixturevalue(
        "client"
    )

    queue = TaskQueue(
        redis_db
    )

    worker_id = uuid4()

    registry = WorkerRegistry(
        client=redis_db,
        ttl_seconds=60,
    )

    registry.register(
        worker_id
    )

    submitted_job = queue.enqueue(
        Job(
            type="fail",
            data={},
            max_attempts=1,
        )
    )

    claimed_job = queue.claim_job(
        worker_id
    )

    assert claimed_job is not None

    assert claimed_job.id == submitted_job.id

    assert claimed_job.claim_token is not None

    failed_job = queue.fail_job(
        job_id=claimed_job.id,
        worker_id=worker_id,
        claim_token=claimed_job.claim_token,
        error="Dashboard integration test failure",
    )

    assert failed_job.status == JobStatus.FAILED

    # Missing administrative token.

    unauthorized_response = client.get(
        "/dlq"
    )

    assert unauthorized_response.status_code == 403

    # Incorrect administrative token.

    wrong_token_response = client.get(
        "/dlq",
        headers={
            "X-DTQ-Admin-Token": "invalid-token",
        },
    )

    assert wrong_token_response.status_code == 403

    # Correct administrative token.

    admin_headers = {
        "X-DTQ-Admin-Token": admin_token,
    }

    dlq_response = client.get(
        "/dlq",
        headers=admin_headers,
    )

    assert dlq_response.status_code == 200

    dead_letter_jobs = dlq_response.json()

    assert len(dead_letter_jobs) == 1

    assert dead_letter_jobs[0]["id"] == str(
        failed_job.id
    )

    # The configured token must not be
    # embedded in any frontend resource.

    for path in (
        "/dashboard/",
        "/dashboard/js/api.js",
        "/dashboard/js/management.js",
    ):

        response = client.get(path)

        assert response.status_code == 200

        assert admin_token not in response.text

    # Redrive the failed job.

    redrive_response = client.post(
        f"/dlq/{failed_job.id}/redrive",
        headers=admin_headers,
    )

    assert redrive_response.status_code == 202

    redrive_body = redrive_response.json()

    assert redrive_body["source_job_id"] == str(
        failed_job.id
    )

    new_job_id = redrive_body["job_id"]

    assert new_job_id != str(failed_job.id)

    # Verify the newly created job.

    new_job_response = client.get(
        f"/jobs/{new_job_id}"
    )

    assert new_job_response.status_code == 200

    new_job = new_job_response.json()

    assert new_job["status"] == "PENDING"

    assert new_job["attempts"] == 0

    # Original failure history must remain.

    original_job_response = client.get(
        f"/jobs/{failed_job.id}"
    )

    assert original_job_response.status_code == 200

    assert (
        original_job_response.json()["status"]
        == "FAILED"
    )

    # The active DLQ must now be empty.

    final_dlq_response = client.get(
        "/dlq",
        headers=admin_headers,
    )

    assert final_dlq_response.status_code == 200

    assert final_dlq_response.json() == []

    # Monitoring must reflect the redrive.

    monitoring_response = client.get(
        "/monitoring/stats"
    )

    assert monitoring_response.status_code == 200

    monitoring = monitoring_response.json()

    assert monitoring["redriven_jobs"] == 1

    assert monitoring["queue_depths"]["dead_letter"] == 0

    assert monitoring["queue_depths"]["ready"] == 1

    assert monitoring["job_counts"]["total"] == 2