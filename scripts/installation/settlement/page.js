import { renderSettlementReview } from "./settlement-review.js";

const root = document.querySelector("#report");
const states = new Set(["ready", "loading", "partial", "error", "unavailable"]);
const localNextStep =
    "Check the launcher output for this attempt. Run python3 -m scripts.installation.demo again to replace this report with a new run, or run python3 -m scripts.installation.demo reset to restore the sample inputs and replace both reports.";
const unavailable = (detail) => ({ state: "unavailable", detail, nextStep: localNextStep });
function modelFrom(value) {
    if (!value || typeof value !== "object" || Array.isArray(value) || !states.has(value.state)) {
        return unavailable("The settlement report could not be read.");
    }
    if (value.state === "unavailable" && !(typeof value.nextStep === "string" && value.nextStep.trim())) {
        return { ...value, nextStep: localNextStep };
    }
    return value;
}
let last;
function show(model) {
    const current = JSON.stringify(model);
    if (current !== last) renderSettlementReview(root, model);
    last = current;
}
async function refresh() {
    try {
        const response = await fetch("report.json", { cache: "no-store", signal: AbortSignal.timeout(3000) });
        if (!response.ok) {
            show(unavailable("No verified settlement report is available for this attempt."));
            return;
        }
        let body;
        try {
            body = await response.json();
        } catch {
            body = undefined;
        }
        show(modelFrom(body));
    } catch {
        last = undefined;
        show(unavailable("The settlement report could not be loaded."));
    } finally {
        setTimeout(refresh, 1500);
    }
}
renderSettlementReview(root, { state: "loading" });
refresh();
