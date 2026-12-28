from datetime import timedelta

import pytest

from common.models import Job, utc_now
from common.queue import TaskQueue


def enqueue_test_jobs(
    redis_db,
    count,
):

    queue = TaskQueue(
        redis_db
    )

    created_at = (
        utc_now() - timedelta(minutes=10)
    )

    jobs = []

    for index in range(count):

        job = queue.enqueue(
            Job(
                type="add",
                data={
                    "a": index,
                    "b": 10,
                },
                max_attempts=3,
                created_at=(
                    created_at
                    + timedelta(seconds=index)
                ),
            )
        )

        jobs.append(job)

    return jobs


def test_recent_jobs_empty(
    client,
):

    response = client.get(
        "/monitoring/jobs"
    )

    assert response.status_code == 200

    assert response.json() == []


def test_recent_jobs_limit_and_order(
    client,
    redis_db,
):

    jobs = enqueue_test_jobs(
        redis_db,
        count=5,
    )

    response = client.get(
        "/monitoring/jobs",
        params={
            "limit": 3,
        },
    )

    assert response.status_code == 200

    body = response.json()

    assert len(body) == 3

    expected_job_ids = [
        str(job.id)
        for job in reversed(jobs[-3:])
    ]

    returned_job_ids = [
        job["id"]
        for job in body
    ]

    assert returned_job_ids == expected_job_ids

    for item in body:

        assert item["type"] == "add"

        assert item["status"] == "PENDING"

        assert item["attempts"] == 0

        assert item["max_attempts"] == 3

        assert "created_at" in item

        assert "started_at" in item

        assert "completed_at" in item

        assert item["started_at"] is None

        assert item["completed_at"] is None

        # The monitoring endpoint must not
        # return full job payloads or results.

        assert "data" not in item

        assert "result" not in item

        assert "error" not in item

        assert "claim_token" not in item


def test_recent_jobs_default_limit(
    client,
    redis_db,
):

    jobs = enqueue_test_jobs(
        redis_db,
        count=21,
    )

    response = client.get(
        "/monitoring/jobs"
    )

    assert response.status_code == 200

    body = response.json()

    assert len(body) == 20

    expected_job_ids = [
        str(job.id)
        for job in reversed(jobs[-20:])
    ]

    returned_job_ids = [
        job["id"]
        for job in body
    ]

    assert returned_job_ids == expected_job_ids


@pytest.mark.parametrize(
    "invalid_limit",
    [
        0,
        101,
        "invalid",
    ],
)
def test_recent_jobs_invalid_limit(
    client,
    invalid_limit,
):

    response = client.get(
        "/monitoring/jobs",
        params={
            "limit": invalid_limit,
        },
    )

    assert response.status_code == 422


def test_dashboard_live_components(
    client,
):

    response = client.get(
        "/dashboard/"
    )

    assert response.status_code == 200

    required_elements = [
        "auto-refresh",
        "refresh-interval",
        "job-status-chart",
        "queue-depth-chart",
        "worker-table-body",
        "recent-jobs-table-body",
    ]

    for element_id in required_elements:

        assert (
            f'id="{element_id}"'
            in response.text
        )


def test_dashboard_live_javascript(
    client,
):

    api_response = client.get(
        "/dashboard/js/api.js"
    )

    components_response = client.get(
        "/dashboard/js/components.js"
    )

    app_response = client.get(
        "/dashboard/js/app.js"
    )

    assert api_response.status_code == 200

    assert components_response.status_code == 200

    assert app_response.status_code == 200

    assert "getRecentJobs" in api_response.text

    assert (
        "renderBarChart"
        in components_response.text
    )

    assert (
        "renderWorkerTable"
        in components_response.text
    )

    assert (
        "renderRecentJobsTable"
        in components_response.text
    )

    assert (
        "scheduleNextRefresh"
        in app_response.text
    )

    assert (
        "handleVisibilityChange"
        in app_response.text
    )