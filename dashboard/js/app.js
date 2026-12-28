import {
    getReadiness,
    getMonitoringStats,
    getWorkerMonitoring,
    getRecentJobs
} from "./api.js";


import {
    renderMetrics,
    formatTimestamp,
    setConnectionStatus,
    renderBarChart,
    renderWorkerTable,
    renderRecentJobsTable
} from "./components.js";

import {
    initializeManagement
} from "./management.js";

const RECENT_JOBS_LIMIT = 20;

const DEFAULT_REFRESH_INTERVAL_MS = 5000;

const ALLOWED_REFRESH_INTERVALS = new Set(
    [
        2000,
        5000,
        10000,
        30000
    ]
);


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

    autoRefresh: document.getElementById(
        "auto-refresh"
    ),

    refreshInterval: document.getElementById(
        "refresh-interval"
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

    jobStatusChart: document.getElementById(
        "job-status-chart"
    ),

    queueDepthChart: document.getElementById(
        "queue-depth-chart"
    ),

    workerTableBody: document.getElementById(
        "worker-table-body"
    ),

    recentJobsTableBody: document.getElementById(
        "recent-jobs-table-body"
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

    workerMonitoring: null,

    recentJobs: null,

    refreshTimerId: null,

    refreshRequested: false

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


function renderJobStatusChart(
    monitoringStats
) {

    const counts = monitoringStats?.job_counts;

    renderBarChart(
        elements.jobStatusChart,
        [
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
            }
        ],
        "share"
    );

}


function renderQueueDepthChart(
    monitoringStats
) {

    const depths = monitoringStats?.queue_depths;

    renderBarChart(
        elements.queueDepthChart,
        [
            {
                label: "Ready",
                value: depths?.ready,
                tone: "default"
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
        ],
        "max"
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

    renderJobStatusChart(
        state.monitoringStats
    );

    renderQueueDepthChart(
        state.monitoringStats
    );

    renderWorkerTable(
        elements.workerTableBody,
        state.workerMonitoring?.workers
    );

    renderRecentJobsTable(
        elements.recentJobsTableBody,
        state.recentJobs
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


function setLoading(
    loading
) {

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


function hasPreviousData() {

    return (
        state.monitoringStats !== null
        && state.workerMonitoring !== null
        && state.recentJobs !== null
    );

}


function getRefreshInterval() {

    const selectedInterval = Number(
        elements.refreshInterval.value
    );

    if (
        ALLOWED_REFRESH_INTERVALS.has(
            selectedInterval
        )
    ) {

        return selectedInterval;

    }

    return DEFAULT_REFRESH_INTERVAL_MS;

}


function clearRefreshTimer() {

    if (state.refreshTimerId !== null) {

        clearTimeout(
            state.refreshTimerId
        );

        state.refreshTimerId = null;

    }

}


function scheduleNextRefresh() {

    clearRefreshTimer();

    if (
        !elements.autoRefresh.checked
        || document.hidden
        || state.loading
    ) {

        return;

    }

    state.refreshTimerId = setTimeout(
        () => {

            state.refreshTimerId = null;

            void refreshDashboard();

        },
        getRefreshInterval()
    );

}

function requestMonitoringRefresh() {

    if (state.loading) {

        state.refreshRequested = true;

        return;

    }

    void refreshDashboard();

}

async function refreshDashboard() {

    if (state.loading) {

        return;

    }

    clearRefreshTimer();

    setLoading(true);

    if (!hasPreviousData()) {

        setConnectionStatus(
            elements.connectionStatus,
            "loading",
            "Connecting..."
        );

    }

    try {

        const results = await Promise.allSettled(
            [
                getReadiness(),
                getMonitoringStats(),
                getWorkerMonitoring(),
                getRecentJobs(RECENT_JOBS_LIMIT)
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
            workerResult,
            jobsResult
        ] = results;

        if (
            readinessResult.value?.status
            !== "ready"
        ) {

            throw new Error(
                "Backend is not ready."
            );

        }

        if (
            !Array.isArray(
                jobsResult.value
            )
        ) {

            throw new Error(
                "Invalid recent jobs response."
            );

        }

        state.monitoringStats = (
            monitoringResult.value
        );

        state.workerMonitoring = (
            workerResult.value
        );

        state.recentJobs = (
            jobsResult.value
        );

        renderDashboard();

        clearError();

        setConnectionStatus(
            elements.connectionStatus,
            "online",
            "Available"
        );

    } catch (error) {

        const hasSnapshot = hasPreviousData();

        setConnectionStatus(
            elements.connectionStatus,
            "error",
            hasSnapshot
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
                hasSnapshot
                    ? " Showing the last successful snapshot."
                    : ""
            )
        );

    } finally {

        setLoading(false);

        if (state.refreshRequested) {

            state.refreshRequested = false;

            void refreshDashboard();

        } else {

            scheduleNextRefresh();

        }

    }

}


function handleAutoRefreshChange() {

    clearRefreshTimer();

    if (elements.autoRefresh.checked) {

        if (!document.hidden) {

            void refreshDashboard();

        }

    }

}


function handleRefreshIntervalChange() {

    scheduleNextRefresh();

}


function handleVisibilityChange() {

    if (document.hidden) {

        clearRefreshTimer();

        return;

    }

    if (elements.autoRefresh.checked) {

        void refreshDashboard();

    }

}


function initializeDashboard() {

    renderDashboard();

    elements.refreshButton.addEventListener(
        "click",
        refreshDashboard
    );

    elements.autoRefresh.addEventListener(
        "change",
        handleAutoRefreshChange
    );

    elements.refreshInterval.addEventListener(
        "change",
        handleRefreshIntervalChange
    );

    document.addEventListener(
        "visibilitychange",
        handleVisibilityChange
    );

    initializeManagement(
        {
            onJobChanged: requestMonitoringRefresh
        }
    );

    void refreshDashboard();

}


initializeDashboard();