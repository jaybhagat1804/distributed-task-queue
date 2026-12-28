import {
    ApiError,
    submitJob,
    getJobs,
    getJob,
    getDeadLetterJobs,
    redriveJob
} from "./api.js";


import {
    renderRecentJobsTable,
    renderDeadLetterTable,
    renderJobInspection
} from "./components.js";


const MAX_VISIBLE_JOBS = 50;


const TASK_PAYLOAD_EXAMPLES = {

    add: {
        a: 10,
        b: 20
    },

    multiply: {
        a: 5,
        b: 6
    },

    sleep: {
        seconds: 10
    },

    echo: {
        message: "Hello from DTQ"
    },

    fail: {}

};


const UUID_PATTERN = (
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
);


const byId = id => document.getElementById(id);


const elements = {

    dashboard: byId("dashboard"),

    submitForm: byId("job-submit-form"),

    taskType: byId("task-type"),

    taskPayload: byId("task-payload"),

    submitButton: byId("submit-job-button"),

    submitMessage: byId("submit-job-message"),

    filterForm: byId("job-filter-form"),

    statusFilter: byId("job-status-filter"),

    loadJobsButton: byId("load-jobs-button"),

    filterMessage: byId("job-filter-message"),

    jobSearchTableBody: byId(
        "job-search-table-body"
    ),

    inspectionPanel: byId(
        "job-inspection-panel"
    ),

    inspectionForm: byId(
        "job-inspection-form"
    ),

    inspectionJobId: byId(
        "inspection-job-id"
    ),

    inspectButton: byId(
        "inspect-job-button"
    ),

    inspectionMessage: byId(
        "inspection-message"
    ),

    inspectionDetails: byId(
        "inspection-details"
    ),

    inspectionSummary: byId(
        "inspection-summary"
    ),

    inspectionPayload: byId(
        "inspection-payload"
    ),

    inspectionResult: byId(
        "inspection-result"
    ),

    dlqForm: byId("dlq-access-form"),

    adminToken: byId("dlq-admin-token"),

    loadDlqButton: byId("load-dlq-button"),

    lockDlqButton: byId("lock-dlq-button"),

    dlqMessage: byId("dlq-message"),

    dlqTableBody: byId("dlq-table-body")

};


const state = {

    submitting: false,

    filtering: false,

    inspecting: false,

    dlqBusy: false

};


let onJobChanged = () => {};


/* Common utilities */

function showMessage(
    element,
    kind,
    message
) {

    element.dataset.kind = kind;

    element.textContent = message;

    element.hidden = false;

}


function clearMessage(element) {

    element.textContent = "";

    element.hidden = true;

}


function getErrorMessage(error) {

    if (error instanceof ApiError) {

        switch (error.status) {

            case 403:

                return (
                    "Access denied. Check the administrative token."
                );

            case 404:

                return "The requested job was not found.";

            case 409:

                return (
                    "The operation conflicts with the current job state."
                );

            case 422:

                return (
                    "Invalid request. Check the supplied values."
                );

            case 503:

                return (
                    "The requested backend service is unavailable or disabled."
                );

            default:

                return error.message;

        }

    }

    return (
        error instanceof Error
            ? error.message
            : "Unexpected operation error."
    );

}


function getWriteErrorMessage(error) {

    let message = getErrorMessage(error);

    if (
        !(error instanceof ApiError)
        || error.status === null
        || error.status >= 500
    ) {

        message += (
            " The operation may already have been accepted. " +
            "Check the job state before trying again."
        );

    }

    return message;

}


/* Job submission */

function updatePayloadExample() {

    const taskType = elements.taskType.value;

    const example = (
        TASK_PAYLOAD_EXAMPLES[taskType] ?? {}
    );

    elements.taskPayload.value = JSON.stringify(
        example,
        null,
        4
    );

}


function validatePayload(rawPayload) {

    if (!rawPayload.trim()) {

        throw new Error(
            "A JSON payload is required."
        );

    }

    let payload;

    try {

        payload = JSON.parse(rawPayload);

    } catch {

        throw new Error(
            "Invalid JSON payload. Check the JSON syntax."
        );

    }

    // Reject non-finite numeric values produced
    // by parsing excessively large JSON numbers.

    const pending = [payload];

    while (pending.length > 0) {

        const value = pending.pop();

        if (
            typeof value === "number"
            && !Number.isFinite(value)
        ) {

            throw new Error(
                "JSON numbers must be finite."
            );

        }

        if (
            value !== null
            && typeof value === "object"
        ) {

            for (const child of Object.values(value)) {

                pending.push(child);

            }

        }

    }

    return payload;

}


async function handleJobSubmission(
    event
) {

    event.preventDefault();

    if (state.submitting) {

        return;

    }

    clearMessage(
        elements.submitMessage
    );

    let payload;

    const taskType = elements.taskType.value;

    try {

        payload = validatePayload(
            elements.taskPayload.value
        );

    } catch (error) {

        showMessage(
            elements.submitMessage,
            "error",
            getErrorMessage(error)
        );

        return;

    }

    state.submitting = true;

    elements.submitButton.disabled = true;

    elements.taskType.disabled = true;

    elements.taskPayload.disabled = true;

    elements.submitButton.textContent = (
        "Submitting..."
    );

    try {

        const job = await submitJob(
            taskType,
            payload
        );

        showMessage(
            elements.submitMessage,
            "success",
            `Job submitted successfully. Job ID: ${job.id}`
        );

        elements.inspectionJobId.value = job.id;

        onJobChanged();

    } catch (error) {

        showMessage(
            elements.submitMessage,
            "error",
            getWriteErrorMessage(error)
        );

    } finally {

        state.submitting = false;

        elements.submitButton.disabled = false;

        elements.taskType.disabled = false;

        elements.taskPayload.disabled = false;

        elements.submitButton.textContent = (
            "Submit job"
        );

    }

}


/* Job filtering */

async function handleJobFiltering(
    event
) {

    event.preventDefault();

    if (state.filtering) {

        return;

    }

    state.filtering = true;

    elements.loadJobsButton.disabled = true;

    elements.statusFilter.disabled = true;

    elements.loadJobsButton.textContent = (
        "Loading..."
    );

    const selectedStatus = (
        elements.statusFilter.value
    );

    showMessage(
        elements.filterMessage,
        "info",
        "Loading matching jobs..."
    );

    try {

        const jobs = await getJobs(
            selectedStatus
        );

        if (!Array.isArray(jobs)) {

            throw new Error(
                "Invalid jobs response."
            );

        }

        const visibleJobs = jobs.slice(
            0,
            MAX_VISIBLE_JOBS
        );

        renderRecentJobsTable(
            elements.jobSearchTableBody,
            visibleJobs
        );

        showMessage(
            elements.filterMessage,
            "success",
            (
                `Showing ${visibleJobs.length} ` +
                `of ${jobs.length} matching jobs.`
            )
        );

    } catch (error) {

        renderRecentJobsTable(
            elements.jobSearchTableBody,
            null
        );

        showMessage(
            elements.filterMessage,
            "error",
            getErrorMessage(error)
        );

    } finally {

        state.filtering = false;

        elements.loadJobsButton.disabled = false;

        elements.statusFilter.disabled = false;

        elements.loadJobsButton.textContent = (
            "Load jobs"
        );

    }

}


/* Individual job inspection */

async function inspectJob(
    rawJobId
) {

    if (state.inspecting) {

        return;

    }

    const jobId = rawJobId.trim();

    if (!UUID_PATTERN.test(jobId)) {

        elements.inspectionDetails.hidden = true;

        showMessage(
            elements.inspectionMessage,
            "error",
            "Enter a valid job UUID."
        );

        return;

    }

    state.inspecting = true;

    elements.inspectButton.disabled = true;

    elements.inspectionJobId.disabled = true;

    elements.inspectionJobId.value = jobId;

    elements.inspectionDetails.hidden = true;

    elements.inspectButton.textContent = (
        "Inspecting..."
    );

    clearMessage(
        elements.inspectionMessage
    );

    try {

        const job = await getJob(jobId);

        renderJobInspection(
            elements.inspectionSummary,
            elements.inspectionPayload,
            elements.inspectionResult,
            job
        );

        elements.inspectionDetails.hidden = false;

        showMessage(
            elements.inspectionMessage,
            "success",
            "Job details retrieved successfully."
        );

    } catch (error) {

        showMessage(
            elements.inspectionMessage,
            "error",
            getErrorMessage(error)
        );

    } finally {

        state.inspecting = false;

        elements.inspectButton.disabled = false;

        elements.inspectionJobId.disabled = false;

        elements.inspectButton.textContent = (
            "Inspect job"
        );

    }

}


function handleJobInspection(event) {

    event.preventDefault();

    void inspectJob(
        elements.inspectionJobId.value
    );

}


/* Dead Letter Queue administration */

function setDlqLoading(loading) {

    state.dlqBusy = loading;

    elements.adminToken.disabled = loading;

    elements.loadDlqButton.disabled = loading;

    elements.lockDlqButton.disabled = loading;

    elements.loadDlqButton.textContent = (
        loading
            ? "Processing..."
            : "Load dead-letter jobs"
    );

    const redriveButtons = (
        elements.dlqTableBody.querySelectorAll(
            "[data-redrive-job]"
        )
    );

    for (const button of redriveButtons) {

        button.disabled = loading;

    }

}


function readAdminToken() {

    const token = elements.adminToken.value.trim();

    if (!token) {

        throw new Error(
            "Enter the DLQ administrative token."
        );

    }

    return token;

}


async function fetchAndRenderDlq(
    token
) {

    const jobs = await getDeadLetterJobs(
        token
    );

    if (!Array.isArray(jobs)) {

        throw new Error(
            "Invalid Dead Letter Queue response."
        );

    }

    renderDeadLetterTable(
        elements.dlqTableBody,
        jobs
    );

    return jobs.length;

}


async function handleLoadDlq(
    event
) {

    event.preventDefault();

    if (state.dlqBusy) {

        return;

    }

    let token;

    try {

        token = readAdminToken();

    } catch (error) {

        showMessage(
            elements.dlqMessage,
            "error",
            getErrorMessage(error)
        );

        return;

    }

    renderDeadLetterTable(
        elements.dlqTableBody,
        null
    );

    setDlqLoading(true);

    showMessage(
        elements.dlqMessage,
        "info",
        "Loading dead-letter jobs..."
    );

    try {

        const count = await fetchAndRenderDlq(
            token
        );

        showMessage(
            elements.dlqMessage,
            "success",
            `Loaded ${count} dead-letter jobs.`
        );

    } catch (error) {

        renderDeadLetterTable(
            elements.dlqTableBody,
            null
        );

        showMessage(
            elements.dlqMessage,
            "error",
            getErrorMessage(error)
        );

    } finally {

        setDlqLoading(false);

    }

}


function clearDlqAccess() {

    elements.adminToken.value = "";

    renderDeadLetterTable(
        elements.dlqTableBody,
        null
    );

    clearMessage(
        elements.dlqMessage
    );

}


async function handleRedrive(
    jobId
) {

    if (state.dlqBusy) {

        return;

    }

    let token;

    try {

        token = readAdminToken();

    } catch (error) {

        showMessage(
            elements.dlqMessage,
            "error",
            getErrorMessage(error)
        );

        return;

    }

    const confirmed = window.confirm(
        `Redrive failed job ${jobId}?\n\n` +
        "A new job will be created with a fresh retry budget."
    );

    if (!confirmed) {

        return;

    }

    setDlqLoading(true);

    showMessage(
        elements.dlqMessage,
        "info",
        "Redriving job..."
    );

    try {

        const response = await redriveJob(
            jobId,
            token
        );

        const successMessage = (
            "Job redriven successfully. " +
            `New job ID: ${response.job_id}`
        );

        elements.inspectionJobId.value = (
            response.job_id
        );

        renderDeadLetterTable(
            elements.dlqTableBody,
            null
        );

        onJobChanged();

        // Redrive has already succeeded.
        // Reloading the DLQ is a separate operation.

        try {

            await fetchAndRenderDlq(
                token
            );

            showMessage(
                elements.dlqMessage,
                "success",
                successMessage
            );

        } catch {

            showMessage(
                elements.dlqMessage,
                "success",
                (
                    successMessage +
                    " Reload the DLQ to refresh its contents."
                )
            );

        }

    } catch (error) {

        renderDeadLetterTable(
            elements.dlqTableBody,
            null
        );

        showMessage(
            elements.dlqMessage,
            "error",
            getWriteErrorMessage(error)
        );

    } finally {

        setDlqLoading(false);

    }

}


/* Event delegation */

function handleDashboardClick(event) {

    if (!(event.target instanceof Element)) {

        return;

    }

    const inspectButton = event.target.closest(
        "[data-inspect-job]"
    );

    if (inspectButton) {

        elements.inspectionPanel.scrollIntoView(
            {
                block: "start"
            }
        );

        void inspectJob(
            inspectButton.dataset.inspectJob
        );

        return;

    }

    const redriveButton = event.target.closest(
        "[data-redrive-job]"
    );

    if (redriveButton) {

        void handleRedrive(
            redriveButton.dataset.redriveJob
        );

    }

}


/* Initialization */

export function initializeManagement(
    {
        onJobChanged: callback
    }
) {

    if (typeof callback === "function") {

        onJobChanged = callback;

    }

    updatePayloadExample();

    elements.taskType.addEventListener(
        "change",
        updatePayloadExample
    );

    elements.submitForm.addEventListener(
        "submit",
        handleJobSubmission
    );

    elements.filterForm.addEventListener(
        "submit",
        handleJobFiltering
    );

    elements.inspectionForm.addEventListener(
        "submit",
        handleJobInspection
    );

    elements.dlqForm.addEventListener(
        "submit",
        handleLoadDlq
    );

    elements.lockDlqButton.addEventListener(
        "click",
        clearDlqAccess
    );

    elements.adminToken.addEventListener(
        "input",
        () => {

            renderDeadLetterTable(
                elements.dlqTableBody,
                null
            );

            clearMessage(
                elements.dlqMessage
            );

        }
    );

    elements.statusFilter.addEventListener(
        "change",
        () => {

            renderRecentJobsTable(
                elements.jobSearchTableBody,
                null
            );

            showMessage(
                elements.filterMessage,
                "info",
                "Click Load jobs to apply the selected filter."
            );

        }
    );

    elements.dashboard.addEventListener(
        "click",
        handleDashboardClick
    );

}