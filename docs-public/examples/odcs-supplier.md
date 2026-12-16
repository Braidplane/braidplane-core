# Catch a bad supplier price before it reaches your catalog

Northstar sells a bottle for €2.10. What happens if tomorrow’s feed lists
a negative price? Run three offers through Braidplane, then check the
destination yourself. Finally, repair a renamed column and verify that
the new price of €2.40 reaches the catalog.

## What you need

- An [authenticated CLI](../getting-started/cli.md) and a workspace where you can manage
  projects, connections, queries, contracts, bindings, deployments and runs.
  Use an existing unprotected environment called `dev`, or substitute yours.
- An empty PostgreSQL database for this exercise. Use `psql` as its setup
  owner. Give Braidplane a separate role with schema access, `SELECT` on
  `northstar` and `SELECT`, `INSERT` and `UPDATE` on `offers`.
- A dedicated Git repository with an initialized `main` branch. You need
  push access. Braidplane needs its own read/write connection.
  Both systems must be reachable from Braidplane.
- Bash, Git, `jq`, `sed`, `diff` and the PostgreSQL client.

If you want a Proof receipt, use a managed GitHub or GitLab connection
for this repository. Skip only the lines that use `git.json` or `git-token`.
Still create `supplier-db`. Use your managed connection slug for `supplier-git`.
Plain Git works for the rest of the walkthrough.

Keep the same Bash session throughout. Use a new private folder outside Git.
Set `umask 077` before creating files.
Save these files there under the names shown.

| Files | Purpose |
|---|---|
| [setup.sql](files/supplier/setup.sql) | Create the input and destination tables |
| [postgres.json](files/supplier/postgres.json) and [git.json](files/supplier/git.json) | Connect the database and repository |
| [read.json](files/supplier/read.json) and [write.json](files/supplier/write.json) | Read Northstar rows and insert or update offers |
| [offer.json](files/supplier/offer.json) | Define the normalized offer in ODCS v3.2.0 |
| [prices.pipeline.yaml](files/supplier/prices.pipeline.yaml) | Map the source fields and check each offer |

## 1. Prepare the database and workspace

Set your [PostgreSQL connection](../connectors/postgresql.md) for `psql`
using `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER` and your usual secure
authentication. Check the database name before loading anything.

```bash
psql -X -c '\conninfo'
```

Continue only in your empty practice database. Replace `supplier_reader_writer`
with your Braidplane database role. Keep TLS verification enabled.

```bash
psql -X -v ON_ERROR_STOP=1 -f setup.sql
psql -X -v ON_ERROR_STOP=1 -c '
  GRANT SELECT ON northstar TO supplier_reader_writer;
  GRANT SELECT, INSERT, UPDATE ON offers TO supplier_reader_writer;'
```

Replace the placeholders in both connection files. Use the same database
and the initialized Git repository. Save the database role’s password in
`postgres-password` and the repository token in `git-token`, without trailing
newlines. Keep both out of Git. Your own Git login is separate.

```bash
chmod 600 postgres-password
chmod 600 git-token
export BRAIDPLANE_PROJECT=supplier-lab BRAIDPLANE_ENVIRONMENT=dev
braidplane organization get
braidplane project list
braidplane data-source list
```

Check the workspace and confirm that `supplier-lab`, `supplier-db` and
`supplier-git` are unused. Run the commands one at a time. Stop on any unexpected failure.

```bash
braidplane project create --name 'Supplier lab' --slug "$BRAIDPLANE_PROJECT"
braidplane project-environment enable "$BRAIDPLANE_ENVIRONMENT" --default
braidplane data-source test --file postgres.json
braidplane data-source create --file postgres.json
braidplane data-source test --file git.json
braidplane data-source create --file git.json
braidplane query create --data-source supplier-db --name 'Read Northstar' \
  --slug read-northstar --statement-file read.json --row-limit 10 --timeout-seconds 10
braidplane query create --data-source supplier-db --name 'Write offers' \
  --slug write-offers --statement-file write.json --timeout-seconds 10
```

Each connection test should report `succeeded`.

## 2. Import the contract

```bash
braidplane contract create --name 'Supplier offer' --slug supplier-offer --odcs-id supplier-offer
braidplane contract revision create supplier-offer --slug v1 --file offer.json
braidplane contract revision inspect supplier-offer v1 --object offer > v1.json
jq '{document_valid,projection_available,schema_object_id,digest:.revision.digest},
    (.shape.fields[] | select(.name == "quoted_price" or .name == "currency"))' v1.json
```

Expect two `true` flags and object `offer`. The quoted price has two
decimal places and a minimum of zero. The only allowed currency is EUR.
Save the digest. The pipeline uses `supplier-offer`, revision `v1` and object
`offer` at both the transform output and the write input. The read has its
own requirements for the raw columns.

## 3. Import and deploy the pipeline

Use your own clone URL. Commit only the pipeline file. For a protected
branch, use a pull request and wait for merge before importing.

```bash
git clone --branch main '<your-repository-clone-url>' repo
mkdir -p repo/pipelines
cp prices.pipeline.yaml repo/pipelines/
braidplane pipeline validate --local --file repo/pipelines/prices.pipeline.yaml
git -C repo add pipelines/prices.pipeline.yaml
git -C repo commit -m 'Import Northstar prices'
git -C repo push origin main
braidplane project pipeline-backend set "$BRAIDPLANE_PROJECT" \
  --data-source supplier-git --tracked-branch main --pipeline-dir pipelines --mode adopt_existing
braidplane pipeline apply --dir pipelines --pipeline supplier-prices
braidplane data-source-binding bind pricing --pipeline supplier-prices --data-source supplier-db
```

Check that the import reports zero failures. Define these two functions
so you can review and deploy the repair the same way.

```bash
preview_prices() {
  braidplane pipeline validate --file repo/pipelines/prices.pipeline.yaml || return 1
  braidplane pipeline get supplier-prices > pipeline.json || return 1
  jq '.last_applied_commit, .spec.steps[1].transform.output_contract_ref' pipeline.json
  HASH=$(jq -er .current_version_spec_hash pipeline.json) || return 1
  braidplane pipeline deployment preview supplier-prices --spec-hash "$HASH" > preview.json || return 1
  jq '{candidate_spec_hash,candidate_targets,target_changes}' preview.json
}
deploy_prices() {
  braidplane pipeline deploy supplier-prices --spec-hash "$HASH" \
    --preview-digest "$(jq -er .preview_digest preview.json)" \
    --expected-revision "$(jq -er .deployment_revision preview.json)"
}
preview_prices
```

Match the commit to your Git branch. Check that `pricing` points to
`supplier-db` for both `read-northstar` and `write-offers`. If anything
differs, stop and check the branch and binding. Deploy only after review.

```bash
deploy_prices
```

The returned `current_version_spec_hash` should match `$HASH`. If the
preview expired or changed, run `preview_prices` and review it again.

## 4. Check the first three prices

These helpers wait for a terminal result, check the executed version and
read PostgreSQL independently. Expect `true` for the version and status check. Stop if it prints `false`.
Give each run a fresh name, even on retry.

```bash
run_prices() {
  local run="prices-$1"
  braidplane pipeline run start supplier-prices --run-slug "$run" > /dev/null || return 1
  braidplane pipeline run watch "$run" --timeout-seconds 120 --output text || echo "Check the final status below."
  braidplane pipeline run get "$run" --output json > "$run.json" || return 1
  jq '{status:.metadata.status,step:.metadata.step_slug,failure:.timeline.failure}' "$run.json"
  jq -e --arg hash "$HASH" --arg want "${2:-succeeded}" '
    .metadata.pipeline_version_spec_hash == $hash and .metadata.status == $want
  ' "$run.json"
}
read_offers() {
  psql -X -v ON_ERROR_STOP=1 -Atc 'SELECT product_code, currency, quoted_price, unit_price, xmin FROM offers ORDER BY product_code'
}
run_prices first
read_offers
```

Expect `succeeded` and these rows. The last column, PostgreSQL’s `xmin`,
identifies the transaction that wrote the row. Your numbers will differ.

```text
000104|EUR|2.10|2.1000|767
000205|EUR|24.00|24.0000|767
000306|EUR|8.00|8.0000|767
```

## 5. Add a revision without changing the deployment

```bash
jq '.version = "2" |
    .schema[0].quality = [{"type":"text","description":"Must reconcile"}] |
    .schema[0].properties[1].unique = true' offer.json > offer-v2.json
braidplane contract revision create supplier-offer --slug v2 --file offer-v2.json
braidplane contract revision inspect supplier-offer v2 --object offer |
  jq '.coverage[] | select(.state == "unsupported") | .path'
braidplane contract revision impact supplier-offer --from v1 --to v2 > impact.json
jq '.consumers[] | select(.origin == "deployed") |
    {step_slug,port,revision_slug,spec_hash}' impact.json
run_prices pinned
read_offers > baseline.txt
cat baseline.txt
```

Both deployed ports should still show `v1` and the original hash.
The prices stay the same. A successful upsert can change `xmin`, so keep
this fresh baseline. The new text quality rule and product code uniqueness
appear as unsupported. Don’t rely on them to catch duplicates. See
[ODCS support](../getting-started/odcs-support.md) for the full list of checks.

## 6. Find the step that rejects each bad offer

Each run below should fail. The CLI reports a nonzero watch result for a
failed run. Check the final step and `failure.contract` in the saved result.
Each `diff` should print nothing, including for `xmin`. If a row changed
or a run timed out, stop and inspect the run before continuing.

```bash
psql -X -v ON_ERROR_STOP=1 -c "UPDATE northstar SET price_eur = NULL WHERE product_code = '000104'"
run_prices missing failed
read_offers > missing.txt
diff baseline.txt missing.txt
psql -X -v ON_ERROR_STOP=1 -c "UPDATE northstar SET price_eur = '-2.10' WHERE product_code = '000104'"
run_prices negative failed
read_offers > negative.txt
diff baseline.txt negative.txt
psql -X -v ON_ERROR_STOP=1 -c "UPDATE northstar SET price_eur = '2.10', currency = 'usd' WHERE product_code = '000104'"
run_prices currency failed
read_offers > currency.txt
diff baseline.txt currency.txt
```

| Run | Where it stops | What to look for |
|---|---|---|
| `prices-missing` | `read-northstar` | The required `price_eur` is null |
| `prices-negative` | `normalize-northstar` | `quoted_price` fails `min` |
| `prices-currency` | `normalize-northstar` | `currency` fails `enum` |

## 7. Try an empty feed

Restore EUR and save the three source rows before clearing the feed.

```bash
psql -X -v ON_ERROR_STOP=1 -c "
  UPDATE northstar SET currency = 'eur' WHERE product_code = '000104';
  CREATE TABLE saved_prices AS TABLE northstar;
  DELETE FROM northstar;"
run_prices empty
jq '.timeline.snapshots[0].output.details.row_count' prices-empty.json
read_offers > empty.txt
diff baseline.txt empty.txt
psql -X -v ON_ERROR_STOP=1 -c 'INSERT INTO northstar TABLE saved_prices'
```

Expect success, zero rows read and no destination changes. An empty
batch tells you nothing about prices outside that run.

## 8. Repair a renamed column

Northstar now calls its product code `sku`. The bottle price rises to €2.40.

```bash
psql -X -v ON_ERROR_STOP=1 -c "
  ALTER TABLE northstar RENAME COLUMN product_code TO sku;
  UPDATE northstar SET price_eur = '2.40' WHERE sku = '000104';"
run_prices renamed failed
read_offers > renamed.txt
diff baseline.txt renamed.txt
```

Expect `read-northstar` to fail. The first run after the rename may say
`data source unavailable` instead of naming the missing column. Check
the read directly.

```bash
braidplane query execute read-northstar --data-source supplier-db | jq '.payload.rows[0]'
```

If the read shows `sku` and the destination is unchanged, retry once
with `run_prices renamed2 failed`. Look for `contract_missing_required_field`
on `product_code`. Repeat the destination check with
`read_offers > retry.txt && diff baseline.txt retry.txt`.
Resolve any connection error before changing the mapping.

Change the required source field and the SQL expression. Keep
`AS product_code` so the normalized offer still matches `v1`.

```bash
sed -e 's/name: product_code,/name: sku,/' -e 's/TRIM(product_code)/TRIM(sku)/' \
  prices.pipeline.yaml > repo/pipelines/prices.pipeline.yaml
git -C repo diff -- pipelines/prices.pipeline.yaml
braidplane pipeline validate --local --file repo/pipelines/prices.pipeline.yaml
git -C repo add pipelines/prices.pipeline.yaml
git -C repo commit -m 'Read the new Northstar SKU column'
```

**With managed Proof**, configure the [assessment target](../getting-started/proof.md#configure-assessments)
for `pipelines/prices.pipeline.yaml` in this project and environment.
Push the commit to a review branch, open a pull or merge request and
inspect its receipt for that exact commit. Open the receipt link or run
`braidplane proof receipt get '<receipt-slug>'`. Check revision validity and
port compatibility. Static Proof cannot confirm the live header or a write.
Merge the reviewed change before continuing. Plain Git has no managed
receipt. On an unprotected practice branch, use `git -C repo push origin main`.

```bash
braidplane pipeline apply --dir pipelines --pipeline supplier-prices
preview_prices
```

Confirm a new hash, the same database and the same two operations.
After review, deploy and check the bottle again.

```bash
deploy_prices
run_prices repaired
read_offers
```

Expect `succeeded` and three rows. The first now starts with
`000104|EUR|2.40|2.4000`. The other two prices stay at €24 and €8.
Keep the run JSON and the contract digest if you want to compare results.
Remove the practice resources and local credential files when you’re done.
