# Settlement Review demo

Settlement Review is an example Braidplane pipeline that compares a payment
processor’s report with your ledger. The processor reports a €15 refund.
Your ledger shows €20.

The pipeline records the €5 difference in two PostgreSQL tables, one for
transactions and one for batch totals. What happens to those tables if the
next refund has no currency?

<style>
.settlement-demo { width: 100%; aspect-ratio: 16 / 9; background: #0a192a; object-fit: contain; }
/* Leave room for native playback controls above and below the captions. */
@media (max-width: 520px) {
  .settlement-demo { aspect-ratio: 6 / 5; }
}
</style>

<video class="settlement-demo" controls playsinline preload="none" aria-label="Settlement pipeline YAML, SQL, contract failure and PostgreSQL results" src="technical.mp4" poster="../images/settlement-technical.jpg"></video>

[Watch the technical walkthrough (1:05, MP4)](technical.mp4) ·
[Try the shorter local demo](#try-the-local-reconciliation-demo)

The video replays the commands and output from a local run alongside a
capture of the results page. We animated the typing and file edits and
shortened the wait times. The run used synthetic data on Linux arm64 with
the `v0.0.0-demo` development bundle.

## Reproduce the run

Use a fresh copy of the [Core installer with Settlement Review](https://github.com/Braidplane/braidplane-core/blob/main/scripts/installation/INSTALL.md#try-settlement-review-locally).
Run the blocks in order from the extracted directory in one Bash or Zsh session.
**Use only the disposable demo database.** This exercise changes a column
constraint and replaces the sample input. Keep other demo runs stopped.

### Read the query and contract

Open `scripts/installation/settlement/compare-lines.sql`. The `LEFT JOIN`
keeps payments even when the ledger has no matching entry. A missing ledger
amount is valid. In `settlement.pipeline.yaml` in the same directory,
`compare-lines` requires `currency` on every output row. Both
`write-comparisons` and `write-totals` depend on that output.

### Start once and save both reports

```sh
python3 -m scripts.installation.demo --headless
```

Open the printed URL to see the first batch. The page shows a snapshot of
that run. For the next two runs we'll query PostgreSQL directly. Running
the installer command again would clear both reports.

Define a shell function to run `psql` inside the demo database container.

```sh
settlement_sql() {
  python3 -c 'from scripts.installation.demo import Demo
import sys
print(Demo().compose("exec", "-T", "database", "psql",
      "-X", "-P", "null=NULL", "-v", "ON_ERROR_STOP=1", "-U", "settlement",
      "-d", "settlement", data=sys.stdin.read()))'
}
```

Read the amounts in cents and save a sorted copy of every row in both tables.

```sh
cat > rows.sql <<'END'
SELECT provider_event_id AS event, reported_gross AS gross,
       ledger_gross AS ledger, difference
FROM settlement_comparisons ORDER BY line_id;
END
```

```sh
cat > reports.sql <<'END'
SELECT * FROM settlement_comparisons ORDER BY batch_id, line_id;
SELECT * FROM settlement_totals ORDER BY batch_id;
END
```

```sh
settlement_sql < rows.sql
settlement_sql < reports.sql > before.txt
```

For `refund-001`, the payment report shows −1500 and the ledger shows −2000.
The difference is 500 cents (€5). For `unknown-001`, the ledger amount and
difference are both `NULL`.

### Submit a second batch

Save this helper as `batch.py`. It uses the installer's internal Python
modules to submit a new run through Core's API and check the pipeline version.
These modules may change between installer versions.

```sh
cat > batch.py <<'END'
import os
import secrets
from scripts.installation.demo import Demo
from scripts.installation.demo_pipeline import Core, ENV

os.umask(0o077)
demo = Demo()
core = Core(demo)
version = demo.sql("SELECT spec_hash FROM demo_run")
run = "review-" + secrets.token_hex(10)
demo.sql(f"UPDATE demo_run SET run_id = '{run}'")
print("Run", run)
try:
    record = core.run(run, version)
except ValueError:
    record = core.call(ENV + "/runs/" + run)
    if record["metadata"]["status"] != "failed":
        raise
meta = record["metadata"]
assert meta["pipeline_version_spec_hash"] == version
print("Version", version[:12], meta["status"])
if meta["status"] == "failed":
    failure = record["timeline"]["failure"]
    print("Step", failure["step"])
    print("Field", failure["contract"]["field_name"])
    print("Reason", failure["contract"]["reason_code"])
    raise SystemExit(1)
END
```

Allow the source to store a missing currency so the row reaches Core.
Reuse the sample payments as `batch-002` and clear the currency on just the
refund. Leave the pipeline contract unchanged.

```sh
cat > next.sql <<'END'
BEGIN;
ALTER TABLE settlement_demo_lines
  ALTER COLUMN currency DROP NOT NULL;
UPDATE settlement_demo_lines
SET batch_id = 'batch-002', evaluation_id = 'review-002';
UPDATE settlement_demo_lines SET currency = NULL
WHERE provider_event_id = 'refund-001'
RETURNING provider_event_id, currency;
COMMIT;
END
```

```sh
settlement_sql < next.sql
python3 batch.py
```

Expect exit code 1 with the following details. If you see a different error,
stop and check the run before continuing.

```text
Step compare-lines
Field currency
Reason contract_field_validation_failed
```

### Check both tables before fixing the input

```sh
settlement_sql < reports.sql > failed.txt
diff -s before.txt failed.txt
```

Expect `Files before.txt and failed.txt are identical`. The check failed
before either write started. This comparison tests that specific failure.

### Restore the currency and rerun

```sh
cat > fix.sql <<'END'
UPDATE settlement_demo_lines SET currency = 'EUR'
WHERE provider_event_id = 'refund-001'
RETURNING provider_event_id, currency;
END
```

```sh
cat > totals.sql <<'END'
SELECT batch_id, line_count, reported_net, matched_difference
FROM settlement_totals ORDER BY batch_id;
END
```

```sh
settlement_sql < fix.sql
python3 batch.py
settlement_sql < totals.sql
```

Check that the version matches the failed run and the status is `succeeded`.
Each batch now has three comparison rows and one total. The €5 discrepancy
remains because restoring the currency didn't change either refund amount.

```text
batch_id  | line_count | reported_net | matched_difference
-----------+------------+--------------+--------------------
 batch-001 |          3 |        10650 |                500
 batch-002 |          3 |        10650 |                500
(2 rows)
```

When you're done, remove the disposable demo stack and its data.

```sh
python3 -m scripts.installation.demo cleanup
```

## Try the local reconciliation demo

The payment report says you refunded €15. Your books say €20.
Watch Braidplane flag the €5 difference and find a separate €25 payment
missing from your books.

In the sample results, **Gross** shows the amount from the payment report.
**Ledger** shows what’s in your books. Refunds appear as negative amounts.

<video class="settlement-demo" controls playsinline preload="none" aria-label="Settlement Review walkthrough with on-screen captions" src="settlement-review.mp4" poster="../images/settlement-review.jpg"></video>

[Open the captioned video (MP4)](settlement-review.mp4) ·
[Local demo instructions](https://github.com/Braidplane/braidplane-core/blob/main/scripts/installation/INSTALL.md#try-settlement-review-locally)

### Follow the run

From an extracted Core installer that includes the demo, run

```sh
python3 -m scripts.installation.demo
```

The command prints a run ID and opens the results. If the browser stays
closed, open the printed URL on the Docker host.

- Both records show €100 for the first payment.
- The settlement shows a −€15 refund. The ledger shows −€20. The difference is €5.
- The ledger has no entry for the €25 payment, so its difference is unknown.

Choose **View run** and match the run ID to the one in your terminal.
Under **Run lineage**, you can see that the pipeline wrote three comparison
rows and one batch total.

### Recording setup

This silent, captioned walkthrough uses the Linux arm64 development bundle
`v0.0.0-demo` with Core images from `8907283b` and the installer from
[4794001a](https://github.com/Braidplane/braidplane-core/commit/4794001a).
The services were already running. The 30-second edit shows the command,
run ID and selected views of the same run. It omits installation and startup.
See the [setup and warm run measurements](https://github.com/Braidplane/braidplane-core/blob/main/scripts/installation/README.md#local-timing-sample-14-december-2026)
for timing and cache details.
