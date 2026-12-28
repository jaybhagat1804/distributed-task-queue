const REQUEST_TIMEOUT_MS = 10000;


async function requestJson(path) {

    const controller = new AbortController();

    const timeoutId = setTimeout(
        () => controller.abort(),
        REQUEST_TIMEOUT_MS
    );

    try {

        const response = await fetch(
            path,
            {
                method: "GET",

                headers: {
                    Accept: "application/json"
                },

                cache: "no-store",

                signal: controller.signal
            }
        );

        if (!response.ok) {

            throw new Error(
                `Request to ${path} failed ` +
                `with HTTP ${response.status}.`
            );

        }

        return await response.json();

    } catch (error) {

        if (error.name === "AbortError") {

            throw new Error(
                `Request to ${path} timed out.`
            );

        }

        throw error;

    } finally {

        clearTimeout(timeoutId);

    }

}


export function getReadiness() {

    return requestJson("/ready");

}


export function getMonitoringStats() {

    return requestJson("/monitoring/stats");

}


export function getWorkerMonitoring() {

    return requestJson("/monitoring/workers");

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