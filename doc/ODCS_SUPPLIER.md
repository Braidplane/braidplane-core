# Supplier ODCS qualification

Follow ten synthetic CSV feeds through one pipeline. Check the prices in
PostgreSQL, break a required field, then repair the mapping. This local
rehearsal covers part of the v0.6.0 Public Beta evaluation.

## Run the fixtures

Use a clean Core checkout with Bash, Git, Go, OpenSSL, Python 3 and Docker
with its resource reaper enabled. Allow public image and module downloads.
The tests create disposable services and synthetic identities. You need
no cloud account or running Braidplane instance.

From the repository root, record the commit and run these checks.
For the recorded example, use commit
`d6e6ceeae63233ab5fc37ff58e093c03cf9a60dc`.

```sh
export GOWORK=off
git rev-parse HEAD
bash scripts/go-toolchain.sh test -v -short -count=1 \
  ./service/proofreceiptsvc ./service/pipelinesvc ./service/pipelineruntime \
  -run '^Test(SupplierOfferStaticReceipt|SupplierOfferDecimalPinsResolveAndReloadWithoutCatalog|StructuralCheckEmptyTruncatedBackfillAndUnavailable)$'
bash scripts/go-toolchain.sh test -v -count=1 ./service/queriessvc/e2e \
  -run '^TestQueryServiceE2E$/^SupplierPriceDeskUnionAll$'
```

Look for each named test to pass, including the supplier subtest.
A skip or an empty selection gives no evidence. If Docker setup fails,
start Docker and rerun the second test command.

## Follow the checks

1. Open `pkg/testutil/supplierfixture/data/`. Compare `supplier-offer.odcs.json`
   with `supplier-price-desk.pipeline.yaml`. The test imports the JSON through
   the catalog service and inspects object `offer`. The helper in
   `../pinned.go` replaces 22 inline contracts with the reference below.
   Each raw CSV retains its own query contract.
2. The runner reads three offers per supplier from local S3-compatible storage.
   Ten transforms normalize them. A SQL `UNION ALL` feeds one upsert.
   A separate PostgreSQL connection selects all eight offer fields,
   keyed by provider and product code. Compare all 30 rows with
   `expected-baseline.json`, including the exact decimal strings.
3. The test adds `v2` with a text quality rule and `unique: true` on
   `product_code`. Inspection reports both as unsupported. The deployment
   hash stays unchanged. All stored pins still match `v1` and the rerun
   matches the baseline. This example assumes unique SKUs within each
   supplier. It does not test duplicate rejection.
4. Northstar changes its header from `product_code` to `sku`.
   The old query fails its required field check. The repair changes the
   raw declaration and selects `TRIM(sku) AS product_code`. The new version
   keeps the normalized offer contract.
5. The test removes the three old Northstar rows and supplies only the header.
   Expect 27 offers and zero from Northstar. Restore the full feed to get 30.
   A passing empty or truncated batch says nothing about unseen rows.
6. After the failures below, the Cedar update changes its bottle unit price
   from `1.4500` to `2.2000`. Check all 30 rows against `expected-update.json`.

```yaml
output_contract_ref:
  contract_slug: supplier-offer
  revision_slug: v1
  schema_object_id: offer
  representation: rows
```

The same selection applies to the ten named inputs and the sink input.
See [ODCS support](../docs-public/getting-started/odcs-support.md) for admission, mapping and run evidence.

| Northstar change | Expected failure |
|---|---|
| Rename the required product header | `read-northstar` requires `product_code` |
| Remove the `price_eur` header by renaming it | `read-northstar` requires `price_eur` |
| Change 2.10 to −2.10 | `normalize-northstar` rejects `quoted_price` below the minimum |
| Change EUR to USD | `normalize-northstar` rejects `currency` outside the enum |

For each failure the test compares the baseline and PostgreSQL row versions
(`xmin`) before retrying. Even an update with identical prices changes the
row version. Fix the source or mapping before rerunning.

## Read the evidence

On 16 December 2026 the local arm64 macOS run used Go 1.26.11,
SeaweedFS 4.48 and PostgreSQL 18.6. The environment named `prod` exists
only in the disposable fixture. The test uses a Git snapshot and the
deployment store with a system actor. It resolves the deployed specification,
compares it with retained pins and passes the version ID to the runner.
The separate reload test checks operation without catalog access.

The static Proof test uses simulated bindings, validation and receipt
storage for the repaired template. All 22 revision checks passed.
Port compatibility passed for 12 ports. The ten named inputs remained
unverified, as did all 22 runtime payload claims. The receipt cannot
confirm a CSV header or a write. The provider test substitutes new
resource identifiers on each run, so its hashes differ from the template.

```text
supplier-offer/v1 offer  sha256:824de837bffc0ba2f753206ccd726c469cf66445fbcfa03b2aa9555e512e7db8
template                sha256:46f16713b5ba7cb18cbb09ddcc236ac13b00a99af1d5d4451b11ad7f8270b74b
simulated receipt       proof-4e3b11cf193517cb57909018e5f7ba18
original execution      87ac479a448906291938c55f7c42f20f0de6005137f092b8d799297265d2b0d6
repaired execution      b6fdae55618c123d776004d4dc526a0a260de622c3da20fccd4e216f2440a761
```

## Public CLI rehearsal

On 16 December 2026, the public CLI and worker at `6c42556cdd0906f0f434bc866b2ea237ea507dc0`
ran the [three-offer walkthrough](../docs-public/getting-started/odcs-supplier.md)
against disposable PostgreSQL 18.6 and a loopback SSH Git repository.
A synthetic user ran the CLI with a PAT. A second run in a fresh organization
used the published Bash blocks and a dedicated database role with table grants.
The tutorial assumes reachable connections and verified TLS for remote systems.
The local fixtures used loopback settings instead.

Both versions used the v1 digest above. The CLI confirmed each preview digest
and deployment revision. The worker executed these version hashes.

| Version | Spec hash | Independent observation |
|---|---|---|
| Original | `1dc7f98736bc490043064c2adc490f082c2d55bb54aadf0f5c91ccf116e21797` | Three rows including 2.1000. Adding v2 left both deployed references on v1. |
| Repaired | `0a62a61b8421d6c8d43dff277d3f6191c26bddc4313a4251dcf64eecfb6ed500` | Three rows including 2.4000. Other prices stayed at 24.0000 and 8.0000. |

A null price failed at the read. A negative price and USD failed at the
transform. An empty read succeeded with zero rows. The first read after
renaming the column returned `source_query_failed`. A standalone query
showed `sku`, then another run reported missing `product_code`.
All five scenarios preserved destination prices and row versions.
Plain Git returned no Proof link. The simulated receipt above belongs
only to the ten-feed template.

## Pending candidate checks

After Core #919, rerun both commands on the exact release candidate.
Add a present, non-null value of the wrong type on a flat port without
a value rule, such as a string for an optional object. Require a field
and port error before sink dispatch and unchanged destination rows.
A malformed decimal cast exercises a different check.

Repeat the public walkthrough with the actual candidate, including the
managed repository Proof steps. Record the candidate SHA, environment,
contract digest, receipt ID and executed spec hashes with the destination
comparison. Keep the candidate unqualified until those checks pass.
