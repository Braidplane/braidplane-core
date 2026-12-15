// Run from a Core checkout against a trusted installer archive.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
	existsSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { chromium } from "../frontend/node_modules/playwright/index.mjs";

const archive = resolve(process.argv[2]);
let browser, page, root, state;
const inventory = () => JSON.parse(readFileSync(join(state, "inventory.json")));
const command = (action = "run") =>
	execFileSync(
		"python3",
		["-m", "scripts.installation.demo", action, "--headless"],
		{
			cwd: root,
			encoding: "utf8",
			stdio: "pipe",
			timeout: 300000,
		},
	).trim();
const docker = (...args) =>
	execFileSync("docker", args, { encoding: "utf8" }).trim();
const sql = (statement) =>
	docker(
		"exec",
		inventory().project + "-database-1",
		"psql",
		"-XAtq",
		"-v",
		"ON_ERROR_STOP=1",
		"-U",
		"settlement",
		"-d",
		"settlement",
		"-c",
		statement,
	);
const expected = JSON.parse(
	readFileSync(
		new URL("./installation/settlement/expected.json", import.meta.url),
	),
);
const seen = new Set();
const warm = [];
async function check(
	action = "run",
	changed = false,
	started = performance.now(),
) {
	const [run, url] = command(action).split("\n");
	const id = run.split(" ")[1];
	assert.match(id, /^review-[a-f0-9]{20}$/);
	assert(!seen.has(id));
	seen.add(id);
	assert.match(url, /^http:\/\/127\.0\.0\.1:\d+\/$/);
	await page.goto(url);
	await page
		.getByText("No ledger match", { exact: true })
		.waitFor({ timeout: 5000 });
	const seconds = (performance.now() - started) / 1000;
	const rows = await page.locator("tbody tr").allTextContents();
	assert.equal(rows.length, 3);
	assert.match(rows[0], /€100\.00€100\.00€0\.00Matched/);
	assert(
		rows[1].includes(changed ? "-€14.00-€20.00€6.00" : "-€15.00-€20.00€5.00"),
	);
	assert(rows[2].includes("€25.00No entryUnavailable"));
	assert.deepEqual(await page.locator("dd").allTextContents(), [
		"3",
		"2",
		changed ? "€107.50" : "€106.50",
		"€3.50",
	]);
	for (const key of ["comparisons", "totals"]) {
		const actual = JSON.parse(
			sql("SELECT json_agg(t ORDER BY t::text) FROM settlement_" + key + " t"),
		);
		assert(actual.every((item) => item.run_id === id));
		if (!changed)
			assert.deepEqual(
				actual.map(({ run_id, ...row }) => row),
				expected[key],
			);
		else
			assert.equal(
				actual.find((item) => key === "totals" || item.event_type === "refund")
					.reported_net,
				key === "totals" ? 10750 : -1450,
			);
	}
	for (const link of ["View run", "View lineage"]) {
		await page.getByRole("link", { name: link }).click();
		await page.waitForURL(
			url + id + ".html" + (link === "View run" ? "" : "#lineage"),
		);
		assert.equal(await page.locator("h1").textContent(), run);
		assert.equal(
			JSON.parse(await page.locator("pre").textContent()).metadata.run_slug,
			id,
		);
		assert.equal(await page.locator("li").count(), 2);
		await page.goto(url);
	}
	console.log(run, seconds.toFixed(3));
	return seconds;
}
function cleanup() {
	const project = inventory().project;
	command("cleanup");
	command("cleanup");
	assert(!existsSync(state));
	for (const kind of ["container", "volume", "network"]) {
		assert.equal(
			docker(
				kind,
				"ls",
				kind === "container" ? "-aq" : "-q",
				"--filter",
				"label=com.docker.compose.project=" + project,
			),
			"",
		);
	}
	assert.equal(
		readFileSync(join(root, "runtime.env"), "utf8"),
		"synthetic sentinel",
	);
}
const temp = mkdtempSync(join(tmpdir(), "settlement-smoke-"));
try {
	browser = await chromium.launch();
	page = await browser.newPage();
	const start = performance.now();
	execFileSync("tar", ["-xzf", archive, "-C", temp]);
	const bundles = readdirSync(temp, { withFileTypes: true }).filter(
		(entry) => entry.isDirectory() && entry.name.startsWith("braidplane-"),
	);
	assert.equal(bundles.length, 1, "Expected one extracted Core bundle");
	root = join(temp, bundles[0].name);
	state = join(root, ".settlement-demo");
	writeFileSync(join(root, "runtime.env"), "synthetic sentinel");
	console.log("fresh", await check("run", false, start));
	for (let n = 0; n < Number(process.argv[3] || 3); n++)
		warm.push(await check());
	warm.sort((a, b) => a - b);
	console.log(
		"warm",
		warm,
		"p50",
		warm[Math.ceil(0.5 * warm.length) - 1],
		"p95",
		warm[Math.ceil(0.95 * warm.length) - 1],
	);
	// Simulate a launcher exit after committing the ID but before submission.
	sql(
		"BEGIN; TRUNCATE settlement_comparisons, settlement_totals; UPDATE demo_run SET run_id='review-00000000000000000000'; COMMIT;",
	);
	await check();
	assert(seen.has("review-00000000000000000000"));
	sql(
		"UPDATE settlement_demo_lines SET reported_gross=-1400, reported_net=-1450 WHERE event_type='refund'",
	);
	await check("run", true);
	await page.locator("table").waitFor();
	await page.route("**/report.json", (route) =>
		route.fulfill({ contentType: "application/json", body: "null" }),
	);
	await page.getByRole("alert").waitFor({ timeout: 5000 });
	assert.equal(await page.locator("table").count(), 0);
	await page.unroute("**/report.json");
	await page.locator("table").waitFor({ timeout: 5000 });
	sql(
		"ALTER TABLE settlement_totals ADD CONSTRAINT reject_report CHECK (false) NOT VALID",
	);
	assert.throws(
		() => command(),
		(e) => /failed.*write-totals/.test(e.stderr),
	);
	assert.equal(sql("SELECT count(*) FROM settlement_comparisons"), "3");
	assert.equal(sql("SELECT count(*) FROM settlement_totals"), "0");
	await page.getByRole("alert").waitFor({ timeout: 5000 });
	assert.equal(await page.locator("table").count(), 0);
	sql("ALTER TABLE settlement_totals DROP CONSTRAINT reject_report");
	await check("reset");
	cleanup();
	await check();
	cleanup();
	console.log("PASS");
} catch (error) {
	console.error(error.stderr || error);
	process.exitCode = 1;
} finally {
	try {
		await browser?.close();
	} finally {
		try {
			if (state && existsSync(state)) command("cleanup");
		} finally {
			// Preserve the inventory and keys if Docker still needs teardown.
			if (state && existsSync(state))
				console.error("Retry demo cleanup in", root);
			else rmSync(temp, { recursive: true, force: true });
		}
	}
}
