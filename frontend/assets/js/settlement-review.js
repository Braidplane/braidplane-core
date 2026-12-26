/**
 * @typedef {{reference: string, kind: string, gross: number, expected: number | null}} Comparison
 * @typedef {{state: "ready", currency: string, net: number, fees: number, comparisons: Comparison[]}} VerifiedBatch
 * @typedef {{
 *     state: "loading" | "partial" | "error" | "unavailable",
 *     detail?: string,
 *     nextStep?: string
 * }} PendingReview
 * @typedef {(PendingReview | VerifiedBatch) &
 *     {runUrl?: string, lineageUrl?: string}} SettlementReview
 */

/** @param {string} tag @param {string} [text] */
function element(tag, text = "") {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
}

/** @param {string} currency */
function moneyFormatter(currency) {
    const format = new Intl.NumberFormat("en-US", { style: "currency", currency });
    const digits = format.resolvedOptions().maximumFractionDigits ?? 0;
    const scale = 10n ** BigInt(digits);
    // Keep the fractional part exact even at the safe integer limit.
    /** @param {number | bigint} amount */
    return (amount) => {
        const value = BigInt(amount);
        const magnitude = value < 0n ? -value : value;
        const fraction = String(magnitude % scale).padStart(digits, "0");
        const formatted = format
            .formatToParts(magnitude / scale)
            .map((part) => (part.type === "fraction" ? fraction : part.value))
            .join("");
        return value < 0n ? `-${formatted}` : formatted;
    };
}

/** @param {VerifiedBatch} batch */
function validBatch(batch) {
    return (
        typeof batch.currency === "string" &&
        /^[A-Z]{3}$/.test(batch.currency) &&
        Number.isSafeInteger(batch.net) &&
        Number.isSafeInteger(batch.fees) &&
        Array.isArray(batch.comparisons) &&
        batch.comparisons.every(
            (row) =>
                typeof row?.reference === "string" &&
                row.reference.trim() &&
                typeof row.kind === "string" &&
                row.kind.trim() &&
                Number.isSafeInteger(row.gross) &&
                (row.expected === null || Number.isSafeInteger(row.expected)),
        )
    );
}

/** @param {HTMLElement} section @param {VerifiedBatch} batch */
function showBatch(section, batch) {
    const money = moneyFormatter(batch.currency);
    const totals = element("dl");
    const review = batch.comparisons.filter((row) => row.gross !== row.expected);
    for (const [label, value] of [
        ["Transactions", String(batch.comparisons.length)],
        ["Needs review", String(review.length)],
        ["Net", money(batch.net)],
        ["Fees", money(batch.fees)],
    ]) {
        const item = element("div");
        item.append(element("dt", label), element("dd", value));
        totals.append(item);
    }
    section.append(totals);
    if (!batch.comparisons.length) {
        section.append(element("p", "No transactions in this batch."));
        return;
    }

    const exceptions = element("ul");
    exceptions.className = "settlement-exceptions";
    exceptions.setAttribute("aria-label", "Transactions needing review");
    const scroll = element("div");
    scroll.className = "settlement-comparisons";
    scroll.tabIndex = 0;
    scroll.setAttribute("role", "region");
    scroll.setAttribute("aria-label", "Settlement comparisons");
    const table = document.createElement("table");
    table.createCaption().textContent = "Settlement and ledger by transaction";
    const header = table.createTHead().insertRow();
    for (const label of ["Transaction", "Type", "Gross", "Ledger", "Difference", "Result"]) {
        const cell = element("th", label);
        cell.setAttribute("scope", "col");
        header.append(cell);
    }
    const body = table.createTBody();
    for (const { reference, kind, gross, expected } of batch.comparisons) {
        const reported = money(gross);
        const ledger = expected === null ? "No entry" : money(expected);
        const difference = expected === null ? "Unavailable" : money(BigInt(gross) - BigInt(expected));
        const result = expected === null ? "No ledger match" : gross === expected ? "Matched" : "Amount differs";
        if (gross !== expected) {
            const item = element("li");
            item.append(element("strong", `${reference} · ${kind}`), element("span", result));
            if (expected === null) {
                item.append(element("span", `Gross ${reported}`), element("span", "Difference unknown"));
            } else {
                item.append(element("span", `Gross ${reported} · Ledger ${ledger}`));
                item.append(element("span", `Difference ${gross > expected ? "+" : ""}${difference}`));
            }
            exceptions.append(item);
        }
        const row = body.insertRow();
        const name = element("th", reference);
        name.setAttribute("scope", "row");
        row.append(name);
        row.insertCell().textContent = kind;
        row.insertCell().textContent = reported;
        row.insertCell().textContent = ledger;
        row.insertCell().textContent = difference;
        row.insertCell().textContent = result;
        row.dataset.review = String(gross !== expected);
    }
    if (exceptions.childElementCount) section.append(exceptions);
    scroll.append(table);
    section.append(scroll);
}

/** @param {unknown} value @returns {string} */
function safeText(value) {
    return typeof value === "string" ? value.trim() : "";
}

/** @param {HTMLElement} root @param {SettlementReview | null | undefined} model */
export function renderSettlementReview(root, model) {
    const section = element("section");
    section.className = "settlement-review";
    section.setAttribute("aria-label", "Settlement review");
    root.replaceChildren(section);

    const report = model && typeof model === "object" && !Array.isArray(model) ? model : {};
    if (report.state === "ready" && validBatch(report)) {
        showBatch(section, report);
    } else {
        const messages = {
            loading: "Checking settlement reports…",
            partial: "One or more reports are incomplete. Check the run before retrying.",
            error: "Settlement review failed. Check the run before retrying.",
            unavailable: "Verified settlement reports are unavailable.",
        };
        const state = Object.hasOwn(messages, report.state) ? report.state : "unavailable";
        const status = element("p", messages[state]);
        status.setAttribute("role", state === "loading" ? "status" : "alert");
        section.append(status);
        if (Object.hasOwn(messages, report.state)) {
            const detail = safeText(report.detail);
            if (detail) section.append(element("p", detail));
            const nextStep = safeText(report.nextStep);
            if (nextStep) section.append(element("p", nextStep));
        }
    }

    const links = element("nav");
    links.setAttribute("aria-label", "Run evidence");
    for (const [label, path] of [
        ["View run", report.runUrl],
        ["View lineage", report.lineageUrl],
    ]) {
        if (!path || !label) continue;
        const url = URL.parse(path, document.baseURI);
        if (!url || !["http:", "https:"].includes(url.protocol) || url.origin !== location.origin) continue;
        const link = document.createElement("a");
        link.href = url.href;
        link.textContent = label;
        links.append(link);
    }
    if (links.childElementCount) section.append(links);
}
