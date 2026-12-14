import { renderSettlementReview } from "./settlement-review.js";

const root = document.querySelector("#report");
let last;
async function refresh() {
    try {
        const response = await fetch("report.json", { cache: "no-store", signal: AbortSignal.timeout(3000) });
        const model = response.ok ? await response.json() : { state: "unavailable" };
        const current = JSON.stringify(model);
        if (current !== last) renderSettlementReview(root, model);
        last = current;
    } catch {
        last = undefined;
        renderSettlementReview(root, { state: "unavailable" });
    } finally {
        setTimeout(refresh, 1500);
    }
}
renderSettlementReview(root, { state: "loading" });
refresh();
