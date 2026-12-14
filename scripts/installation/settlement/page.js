import { renderSettlementReview } from "./settlement-review.js";

const root = document.querySelector("#report");
let last;
async function refresh() {
    let model;
    try {
        const response = await fetch("report.json", { cache: "no-store", signal: AbortSignal.timeout(3000) });
        model = response.ok ? await response.json() : { state: "unavailable" };
    } catch {
        model = { state: "unavailable" };
    }
    const current = JSON.stringify(model);
    if (current !== last) renderSettlementReview(root, model);
    last = current;
    setTimeout(refresh, 1500);
}
renderSettlementReview(root, { state: "loading" });
refresh();
