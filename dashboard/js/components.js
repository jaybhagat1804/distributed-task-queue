const numberFormatter = new Intl.NumberFormat(
    "en-IN"
);


export function formatMetricValue(value) {

    if (
        !Number.isSafeInteger(value)
        || value < 0
    ) {

        return "—";

    }

    return numberFormatter.format(
        value
    );

}


export function formatTimestamp(value) {

    if (!value) {

        return "Not available";

    }

    const date = new Date(value);

    if (Number.isNaN(date.getTime())) {

        return "Not available";

    }

    return date.toLocaleString(
        "en-IN",
        {
            dateStyle: "medium",
            timeStyle: "medium"
        }
    );

}


export function createMetricCard(
    {
        label,
        value,
        tone = "default"
    }
) {

    const card = document.createElement(
        "article"
    );

    card.className = "metric-card";


    const labelElement = document.createElement(
        "p"
    );

    labelElement.className = "metric-label";

    labelElement.textContent = label;


    const valueElement = document.createElement(
        "p"
    );

    valueElement.className = "metric-value";

    valueElement.dataset.tone = tone;

    valueElement.textContent = (
        formatMetricValue(value)
    );


    card.append(
        labelElement,
        valueElement
    );

    return card;

}


export function renderMetrics(
    container,
    metrics
) {

    const fragment = document.createDocumentFragment();

    for (const metric of metrics) {

        fragment.append(
            createMetricCard(metric)
        );

    }

    container.replaceChildren(
        fragment
    );

}


export function setConnectionStatus(
    element,
    state,
    message
) {

    element.dataset.state = state;

    element.textContent = message;

}

export function renderBarChart(
    container,
    items,
    mode = "max"
) {

    const hasValidValues = items.every(
        item => (
            Number.isSafeInteger(item.value)
            && item.value >= 0
        )
    );

    if (!hasValidValues) {

        const message = document.createElement(
            "p"
        );

        message.className = "empty-state";

        message.textContent = (
            "Waiting for monitoring data..."
        );

        container.replaceChildren(message);

        return;

    }

    const values = items.map(
        item => item.value
    );

    const denominator = (
        mode === "share"
            ? values.reduce(
                (sum, value) => sum + value,
                0
            )
            : Math.max(0, ...values)
    );

    const fragment = document.createDocumentFragment();

    for (const item of items) {

        const percentage = (
            denominator > 0
                ? item.value / denominator * 100
                : 0
        );

        const row = document.createElement(
            "div"
        );

        row.className = "chart-row";


        const header = document.createElement(
            "div"
        );

        header.className = "chart-row-header";


        const label = document.createElement(
            "span"
        );

        label.className = "chart-label";

        label.textContent = item.label;


        const value = document.createElement(
            "span"
        );

        value.className = "chart-value";

        value.textContent = (
            mode === "share"
                ? (
                    `${formatMetricValue(item.value)} ` +
                    `(${percentage.toFixed(1)}%)`
                )
                : formatMetricValue(item.value)
        );

        header.append(
            label,
            value
        );


        const track = document.createElement(
            "div"
        );

        track.className = "chart-track";

        track.setAttribute(
            "aria-hidden",
            "true"
        );


        const bar = document.createElement(
            "div"
        );

        bar.className = "chart-bar";

        bar.dataset.tone = (
            item.tone ?? "default"
        );

        bar.style.width = (
            `${Math.min(100, percentage)}%`
        );

        track.append(bar);

        row.append(
            header,
            track
        );

        fragment.append(row);

    }

    container.replaceChildren(
        fragment
    );

}


export function createStatusBadge(
    status
) {

    const badge = document.createElement(
        "span"
    );

    badge.className = "status-badge";

    badge.dataset.status = status;

    badge.textContent = status;

    return badge;

}


function appendTableCell(
    row,
    content,
    className = ""
) {

    const cell = document.createElement(
        "td"
    );

    if (className) {

        cell.className = className;

    }

    if (content instanceof Node) {

        cell.append(content);

    } else {

        cell.textContent = String(
            content ?? "—"
        );

    }

    row.append(cell);

}


function renderEmptyTable(
    tableBody,
    columnCount,
    message
) {

    const row = document.createElement(
        "tr"
    );

    const cell = document.createElement(
        "td"
    );

    cell.colSpan = columnCount;

    cell.className = "empty-state";

    cell.textContent = message;

    row.append(cell);

    tableBody.replaceChildren(row);

}


function formatHeartbeatTTL(
    ttlMilliseconds
) {

    if (
        typeof ttlMilliseconds !== "number"
        || ttlMilliseconds < 0
    ) {

        return "—";

    }

    return (
        `${(ttlMilliseconds / 1000).toFixed(1)} s`
    );

}


export function renderWorkerTable(
    tableBody,
    workers
) {

    if (!Array.isArray(workers)) {

        renderEmptyTable(
            tableBody,
            5,
            "Waiting for worker data..."
        );

        return;

    }

    if (workers.length === 0) {

        renderEmptyTable(
            tableBody,
            5,
            "No registered workers."
        );

        return;

    }

    const fragment = document.createDocumentFragment();

    for (const worker of workers) {

        const row = document.createElement(
            "tr"
        );

        const jobs = (
            worker.running_job_ids ?? []
        );

        let activity;

        if (worker.status === "EXPIRED") {

            activity = (
                jobs.length > 0
                    ? "Recovery pending"
                    : "Expired"
            );

        } else {

            activity = (
                jobs.length > 0
                    ? "Busy"
                    : "Idle"
            );

        }

        appendTableCell(
            row,
            worker.worker_id,
            "identifier"
        );

        appendTableCell(
            row,
            createStatusBadge(
                worker.status
            )
        );

        appendTableCell(
            row,
            activity
        );

        appendTableCell(
            row,
            formatHeartbeatTTL(
                worker.heartbeat_ttl_ms
            )
        );

        appendTableCell(
            row,
            jobs.length > 0
                ? jobs.join("\n")
                : "—",
            "job-id-list"
        );

        fragment.append(row);

    }

    tableBody.replaceChildren(
        fragment
    );

}


export function renderRecentJobsTable(
    tableBody,
    jobs
) {

    if (!Array.isArray(jobs)) {

        renderEmptyTable(
            tableBody,
            5,
            "Waiting for job data..."
        );

        return;

    }

    if (jobs.length === 0) {

        renderEmptyTable(
            tableBody,
            5,
            "No jobs have been submitted."
        );

        return;

    }

    const fragment = document.createDocumentFragment();

    for (const job of jobs) {

        const row = document.createElement(
            "tr"
        );

        appendTableCell(
            row,
            createInspectButton(job.id),
            "identifier"
        );

        appendTableCell(
            row,
            job.type
        );

        appendTableCell(
            row,
            createStatusBadge(
                job.status
            )
        );

        appendTableCell(
            row,
            `${job.attempts}/${job.max_attempts}`
        );

        appendTableCell(
            row,
            formatTimestamp(
                job.created_at
            )
        );

        fragment.append(row);

    }

    tableBody.replaceChildren(
        fragment
    );

}

export function createInspectButton(
    jobId
) {

    const button = document.createElement(
        "button"
    );

    button.type = "button";

    button.className = "job-link";

    button.dataset.inspectJob = jobId;

    button.textContent = jobId;

    return button;

}


function createRedriveButton(
    jobId
) {

    const button = document.createElement(
        "button"
    );

    button.type = "button";

    button.className = (
        "button button-danger button-small"
    );

    button.dataset.redriveJob = jobId;

    button.textContent = "Redrive";

    return button;

}


export function renderDeadLetterTable(
    tableBody,
    jobs
) {

    if (!Array.isArray(jobs)) {

        renderEmptyTable(
            tableBody,
            5,
            "Enter the administrative token and load jobs."
        );

        return;

    }

    if (jobs.length === 0) {

        renderEmptyTable(
            tableBody,
            5,
            "The Dead Letter Queue is empty."
        );

        return;

    }

    const fragment = document.createDocumentFragment();

    for (const job of jobs) {

        const row = document.createElement(
            "tr"
        );

        appendTableCell(
            row,
            createInspectButton(job.id),
            "identifier"
        );

        appendTableCell(
            row,
            job.type
        );

        appendTableCell(
            row,
            `${job.attempts}/${job.max_attempts}`
        );

        appendTableCell(
            row,
            job.error ?? "Not available",
            "failure-reason"
        );

        appendTableCell(
            row,
            createRedriveButton(job.id)
        );

        fragment.append(row);

    }

    tableBody.replaceChildren(
        fragment
    );

}


function createInspectionField(
    label,
    value
) {

    const field = document.createElement(
        "div"
    );

    field.className = "inspection-field";


    const labelElement = document.createElement(
        "p"
    );

    labelElement.className = "inspection-label";

    labelElement.textContent = label;


    const valueElement = document.createElement(
        "div"
    );

    valueElement.className = "inspection-value";

    if (value instanceof Node) {

        valueElement.append(value);

    } else {

        valueElement.textContent = String(
            value ?? "Not available"
        );

    }

    field.append(
        labelElement,
        valueElement
    );

    return field;

}


export function renderJobInspection(
    summaryContainer,
    payloadContainer,
    resultContainer,
    job
) {

    const fields = [

        ["Job ID", job.id],

        ["Task type", job.type],

        [
            "Status",
            createStatusBadge(job.status)
        ],

        [
            "Attempts",
            `${job.attempts}/${job.max_attempts}`
        ],

        [
            "Created at",
            formatTimestamp(job.created_at)
        ],

        [
            "Started at",
            formatTimestamp(job.started_at)
        ],

        [
            "Completed at",
            formatTimestamp(job.completed_at)
        ]

    ];

    const fragment = document.createDocumentFragment();

    for (const [label, value] of fields) {

        fragment.append(
            createInspectionField(
                label,
                value
            )
        );

    }

    summaryContainer.replaceChildren(
        fragment
    );

    payloadContainer.textContent = (
        JSON.stringify(
            job.data,
            null,
            4
        ) ?? "Not available"
    );

    if (job.status === "DONE") {

        resultContainer.textContent = (
            JSON.stringify(
                job.result,
                null,
                4
            ) ?? "Not available"
        );

    } else {

        resultContainer.textContent = (
            "No successful result available."
        );

    }

}