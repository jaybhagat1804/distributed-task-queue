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