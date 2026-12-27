import pytest


def test_dashboard_page(client):

    response = client.get(
        "/dashboard/"
    )

    assert response.status_code == 200

    assert "text/html" in response.headers[
        "content-type"
    ]

    assert "Distributed Task Queue" in response.text

    assert 'id="job-metrics"' in response.text

    assert 'id="queue-metrics"' in response.text

    assert 'id="worker-metrics"' in response.text

    assert 'id="refresh-button"' in response.text

    assert "./css/styles.css" in response.text

    assert "./js/app.js" in response.text


def test_dashboard_trailing_slash_redirect(
    client,
):

    response = client.get(
        "/dashboard",
        follow_redirects=False,
    )

    assert response.status_code == 307

    assert response.headers[
        "location"
    ].endswith("/dashboard/")


@pytest.mark.parametrize(
    ("path", "content_type", "expected_content"),
    [
        (
            "/dashboard/css/styles.css",
            "text/css",
            ".metric-card",
        ),
        (
            "/dashboard/js/api.js",
            "javascript",
            "getMonitoringStats",
        ),
        (
            "/dashboard/js/components.js",
            "javascript",
            "createMetricCard",
        ),
        (
            "/dashboard/js/app.js",
            "javascript",
            "initializeDashboard",
        ),
    ],
)
def test_dashboard_static_resources(
    client,
    path,
    content_type,
    expected_content,
):

    response = client.get(path)

    assert response.status_code == 200

    assert content_type in response.headers[
        "content-type"
    ]

    assert expected_content in response.text


def test_dashboard_existing_api_compatibility(
    client,
):

    ready_response = client.get(
        "/ready"
    )

    assert ready_response.status_code == 200

    stats_response = client.get(
        "/stats"
    )

    assert stats_response.status_code == 200

    monitoring_response = client.get(
        "/monitoring/stats"
    )

    assert monitoring_response.status_code == 200

    workers_response = client.get(
        "/monitoring/workers"
    )

    assert workers_response.status_code == 200

    jobs_response = client.get(
        "/jobs"
    )

    assert jobs_response.status_code == 200