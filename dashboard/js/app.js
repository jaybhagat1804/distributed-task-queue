import {
    getReadiness,
    getMonitoringStats,
    getWorkerMonitoring
} from "./api.js";


import {
    renderMetrics,
    formatTimestamp,
    setConnectionStatus
} from "./components.js";


const elements = {

    dashboard: document.getElementById(
        "dashboard"
    ),

    connectionStatus: document.getElementById(
        "connection-status"
    ),

    refreshButton: document.getElementById(
        "refresh-button"
    ),

    errorMessage: document.getElementById(
        "error-message"
    ),

    jobMetrics: document.getElementById(
        "job-metrics"
    ),

    queueMetrics: document.getElementById(
        "queue-metrics"
    ),

    workerMetrics: document.getElementById(
        "worker-metrics"
    ),

    queueCapturedAt: document.getElementById(
        "queue-captured-at"
    ),

    workerCapturedAt: document.getElementById(
        "worker-captured-at"
    )

};


const state = {

    loading: false,

    monitoringStats: null,

    workerMonitoring: null

};


function renderJobMetrics(
    monitoringStats
) {

    const counts = monitoringStats?.job_counts;

    renderMetrics(
        elements.jobMetrics,
        [
            {
                label: "Total jobs",
                value: counts?.total
            },
            {
                label: "Completed",
                value: counts?.done,
                tone: "success"
            },
            {
                label: "Pending",
                value: counts?.pending,
                tone: "warning"
            },
            {
                label: "Running",
                value: counts?.running,
                tone: "info"
            },
            {
                label: "Failed",
                value: counts?.failed,
                tone: "danger"
            },
            {
                label: "Redriven",
                value: monitoringStats?.redriven_jobs,
                tone: "purple"
            }
        ]
    );

}


function renderQueueMetrics(
    monitoringStats
) {

    const depths = monitoringStats?.queue_depths;

    renderMetrics(
        elements.queueMetrics,
        [
            {
                label: "Ready",
                value: depths?.ready
            },
            {
                label: "Processing",
                value: depths?.processing,
                tone: "info"
            },
            {
                label: "Delayed retries",
                value: depths?.delayed,
                tone: "warning"
            },
            {
                label: "Dead letter",
                value: depths?.dead_letter,
                tone: "danger"
            }
        ]
    );

}


function renderWorkerMetrics(
    workerMonitoring
) {

    const counts = workerMonitoring?.worker_counts;

    renderMetrics(
        elements.workerMetrics,
        [
            {
                label: "Registered",
                value: counts?.registered
            },
            {
                label: "Active",
                value: counts?.active,
                tone: "success"
            },
            {
                label: "Busy",
                value: counts?.busy,
                tone: "info"
            },
            {
                label: "Idle",
                value: counts?.idle
            },
            {
                label: "Expired",
                value: counts?.expired,
                tone: "danger"
            },
            {
                label: "Assigned jobs",
                value: counts?.assigned_jobs
            }
        ]
    );

}


function renderDashboard() {

    renderJobMetrics(
        state.monitoringStats
    );

    renderQueueMetrics(
        state.monitoringStats
    );

    renderWorkerMetrics(
        state.workerMonitoring
    );

    elements.queueCapturedAt.textContent = (
        "Queue snapshot: " +
        formatTimestamp(
            state.monitoringStats?.captured_at
        )
    );

    elements.workerCapturedAt.textContent = (
        "Worker snapshot: " +
        formatTimestamp(
            state.workerMonitoring?.captured_at
        )
    );

}


function setLoading(loading) {

    state.loading = loading;

    elements.refreshButton.disabled = loading;

    elements.refreshButton.textContent = (
        loading
            ? "Refreshing..."
            : "Refresh"
    );

    elements.dashboard.setAttribute(
        "aria-busy",
        String(loading)
    );

}


function showError(message) {

    elements.errorMessage.textContent = message;

    elements.errorMessage.hidden = false;

}


function clearError() {

    elements.errorMessage.textContent = "";

    elements.errorMessage.hidden = true;

}


async function refreshDashboard() {

    if (state.loading) {

        return;

    }

    setLoading(true);

    clearError();

    setConnectionStatus(
        elements.connectionStatus,
        "loading",
        "Refreshing..."
    );

    try {

        const results = await Promise.allSettled(
            [
                getReadiness(),
                getMonitoringStats(),
                getWorkerMonitoring()
            ]
        );

        const failedRequest = results.find(
            result => result.status === "rejected"
        );

        if (failedRequest) {

            throw failedRequest.reason;

        }

        const [
            readinessResult,
            monitoringResult,
            workerResult
        ] = results;

        if (
            readinessResult.value?.status
            !== "ready"
        ) {

            throw new Error(
                "Backend is not ready."
            );

        }

        state.monitoringStats = (
            monitoringResult.value
        );

        state.workerMonitoring = (
            workerResult.value
        );

        renderDashboard();

        setConnectionStatus(
            elements.connectionStatus,
            "online",
            "Available"
        );

    } catch (error) {

        const hasPreviousData = (
            state.monitoringStats !== null
            && state.workerMonitoring !== null
        );

        setConnectionStatus(
            elements.connectionStatus,
            "error",
            hasPreviousData
                ? "Stale data"
                : "Monitoring unavailable"
        );

        const errorMessage = (
            error instanceof Error
                ? error.message
                : "Unexpected monitoring error."
        );

        showError(
            errorMessage +
            (
                hasPreviousData
                    ? " Showing the last successful snapshot."
                    : ""
            )
        );

    } finally {

        setLoading(false);

    }

}


function initializeDashboard() {

    renderDashboard();

    elements.refreshButton.addEventListener(
        "click",
        refreshDashboard
    );

    void refreshDashboard();

}


initializeDashboard();