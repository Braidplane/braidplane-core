import { describe, expect, it } from "vitest";
import { renderSettlementReview } from "../settlement-review.js";

const batch = {
    state: "ready",
    currency: "EUR",
    net: 10650,
    fees: 350,
    comparisons: [
        { reference: "A", kind: "Capture", gross: 10000, expected: 10000 },
        { reference: "B", kind: "Refund", gross: -1500, expected: -2000 },
        { reference: "C", kind: "Capture", gross: 2500, expected: null },
    ],
    runUrl: "./run.html",
    lineageUrl: "/lineage.html",
};

function render(model = batch) {
    const root = document.createElement("main");
    renderSettlementReview(root, model);
    return root;
}

function texts(root, selector) {
    return Array.from(root.querySelectorAll(selector), (node) => node.textContent);
}

describe("settlement review", () => {
    it("keeps the refund difference separate from the unmatched capture", () => {
        const root = render();
        expect(texts(root, "dd")).toEqual(["3", "2", "€106.50", "€3.50"]);
        expect(texts(root, "tbody tr:first-child td")).toEqual(["Capture", "€100.00", "€100.00", "€0.00", "Matched"]);
        expect(texts(root, "tbody tr:nth-child(2) td")).toEqual([
            "Refund",
            "-€15.00",
            "-€20.00",
            "€5.00",
            "Amount differs",
        ]);
        expect(texts(root, "tbody tr:last-child td")).toEqual([
            "Capture",
            "€25.00",
            "No entry",
            "Unavailable",
            "No ledger match",
        ]);
        expect(texts(root, "th[scope=row]")).toEqual(["A", "B", "C"]);
        const exceptions = root.querySelector("ul[aria-label='Transactions needing review']");
        expect(exceptions.nextElementSibling.querySelector("table")).toBeTruthy();
        expect(texts(exceptions, "strong")).toEqual(["B · Refund", "C · Capture"]);
        expect(texts(exceptions, "li:first-child span")).toEqual([
            "Amount differs",
            "Gross -€15.00 · Ledger -€20.00",
            "Difference +€5.00",
        ]);
        expect(texts(exceptions, "li:last-child span")).toEqual([
            "No ledger match",
            "Gross €25.00",
            "Difference unknown",
        ]);
        expect(Array.from(root.querySelectorAll("a"), (link) => link.pathname)).toEqual(["/run.html", "/lineage.html"]);
    });

    it("distinguishes a zero ledger value from a missing entry and accepts changed inputs", () => {
        const root = render({
            ...batch,
            net: -1,
            fees: 0,
            comparisons: [{ reference: "<b>D</b>", kind: "Refund", gross: -1, expected: 0 }],
        });
        expect(texts(root, "dd")).toEqual(["1", "1", "-€0.01", "€0.00"]);
        expect(texts(root, "tbody td")).toEqual(["Refund", "-€0.01", "€0.00", "-€0.01", "Amount differs"]);
        expect(texts(root, "li span")).toEqual(["Amount differs", "Gross -€0.01 · Ledger €0.00", "Difference -€0.01"]);
        expect(root.querySelector("b")).toBeNull();
    });

    it("removes the exception list when the ledger matches every payment", () => {
        const root = render();
        renderSettlementReview(root, {
            ...batch,
            comparisons: batch.comparisons.map((line) => ({ ...line, expected: line.gross })),
        });
        expect(root.querySelector("ul")).toBeNull();
        expect(texts(root, "tbody td:last-child")).toEqual(["Matched", "Matched", "Matched"]);
    });

    it.each([
        ["JPY", 500, "¥500"],
        ["KWD", -2, "-KWD 0.002"],
        ["EUR", Number.MAX_SAFE_INTEGER, "€90,071,992,547,409.91"],
    ])("keeps %s precision", (currency, net, formatted) => {
        expect(texts(render({ ...batch, currency, net }), "dd")[2]).toBe(formatted);
    });

    it.each(["loading", "partial", "error", "unavailable"])("replaces all stale numbers when %s", (state) => {
        const root = render();
        renderSettlementReview(root, { ...batch, state, runUrl: undefined, lineageUrl: undefined });
        expect(root.querySelector("dl, ul, table, a")).toBeNull();
        expect(root.textContent).not.toMatch(/[0-9€]/);
        expect(root.querySelector(state === "loading" ? "[role=status]" : "[role=alert]")).toBeTruthy();
    });

    it("rejects incomplete or imprecise amounts instead of guessing", () => {
        for (const patch of [
            { fees: null },
            { net: 1.1 },
            { net: Number.MAX_SAFE_INTEGER + 1 },
            { comparisons: [{ ...batch.comparisons[0], expected: undefined }] },
        ]) {
            const root = render({ ...batch, ...patch });
            expect(root.querySelector("dl, ul, table")).toBeNull();
            expect(root.textContent).toContain("unavailable");
        }
    });

    it("renders a verified empty batch without unauthorized or external links", () => {
        const root = render({
            ...batch,
            net: 0,
            fees: 0,
            comparisons: [],
            runUrl: "javascript:void(0)",
            lineageUrl: "https://example.com",
        });
        expect(root.textContent).toContain("No transactions");
        expect(root.querySelector("a, ul, table")).toBeNull();
    });
});
