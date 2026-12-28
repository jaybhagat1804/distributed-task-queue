const REQUEST_TIMEOUT_MS = 10000;


export class ApiError extends Error {

    constructor(message, status = null) {

        super(message);

        this.name = "ApiError";

        this.status = status;

    }

}


async function requestJson(
    path,
    {
        method = "GET",
        body,
        headers = {}
    } = {}
) {

    const controller = new AbortController();

    const timeoutId = setTimeout(
        () => controller.abort(),
        REQUEST_TIMEOUT_MS
    );

    const requestHeaders = {
        Accept: "application/json",
        ...headers
    };

    const options = {

        method,

        headers: requestHeaders,

        cache: "no-store",

        signal: controller.signal

    };

    if (body !== undefined) {

        requestHeaders["Content-Type"] = (
            "application/json"
        );

        options.body = JSON.stringify(
            body
        );

    }

    try {

        const response = await fetch(
            path,
            options
        );

        if (!response.ok) {

            throw new ApiError(
                `Request failed with HTTP ${response.status}.`,
                response.status
            );

        }

        return await response.json();

    } catch (error) {

        if (error.name === "AbortError") {

            throw new ApiError(
                "Request timed out."
            );

        }

        if (error instanceof TypeError) {

            throw new ApiError(
                "Unable to communicate with the backend."
            );

        }

        throw error;

    } finally {

        clearTimeout(timeoutId);

    }

}


/* Monitoring APIs */

export function getReadiness() {

    return requestJson("/ready");

}


export function getMonitoringStats() {

    return requestJson(
        "/monitoring/stats"
    );

}


export function getWorkerMonitoring() {

    return requestJson(
        "/monitoring/workers"
    );

}


export function getRecentJobs(
    limit = 20
) {

    const params = new URLSearchParams(
        {
            limit: String(limit)
        }
    );

    return requestJson(
        `/monitoring/jobs?${params.toString()}`
    );

}


/* Job management APIs */

export function submitJob(
    type,
    data
) {

    return requestJson(
        "/jobs",
        {
            method: "POST",
            body: {
                type,
                data
            }
        }
    );

}


export function getJobs(
    status = ""
) {

    if (!status) {

        return requestJson("/jobs");

    }

    const params = new URLSearchParams(
        {
            status
        }
    );

    return requestJson(
        `/jobs?${params.toString()}`
    );

}


export function getJob(
    jobId
) {

    return requestJson(
        `/jobs/${encodeURIComponent(jobId)}`
    );

}


/* Dead Letter Queue administration */

export function getDeadLetterJobs(
    adminToken
) {

    return requestJson(
        "/dlq",
        {
            headers: {
                "X-DTQ-Admin-Token": adminToken
            }
        }
    );

}


export function redriveJob(
    jobId,
    adminToken
) {

    return requestJson(
        `/dlq/${encodeURIComponent(jobId)}/redrive`,
        {
            method: "POST",

            headers: {
                "X-DTQ-Admin-Token": adminToken
            }
        }
    );

}