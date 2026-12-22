# Capture a PostgreSQL result

Capture starts off. It stores business rows separately from run history.
Use it only for a reporting pipeline whose owners have agreed on a lifetime.
The [Applications contract](APPLICATIONS_V1.md#what-proves-an-attempt-produced-these-rows)
defines the access rules. Capture grants no read rights.

## Prepare the destination

The destination owner provisions this table once in the reporting database.

```sql
CREATE TABLE public.braidplane_result_receipts (
    effect text PRIMARY KEY,
    digest text NOT NULL
);
```

Use a dedicated writer with SELECT and INSERT on the receipt table. Reserve
ownership, UPDATE, DELETE and TRUNCATE for the administrator. Protect the
receipt table and its backups along with the business tables. Use ordinary
logged tables with no write-rewriting rules or triggers. Keep receipts across
business table refreshes. The runtime never creates or deletes receipts.

Use a compiled deployment with a pinned, replay-safe PostgreSQL operation.
For each required sink step, declare its table, one unique non-null key, grain
and ordered columns. Each column needs a type (text, bigint or boolean), unit
and nullability. Use integer minor units for money. Group rows in a transform
before the sink. For example, send one row per batch with a text batch key and
bigint cents. Use the exact SQL from `resultcapture.Output.Statement()`.

```sql
INSERT INTO public.totals (batch, cents) SELECT batch, cents FROM input WHERE true ON CONFLICT (batch) DO UPDATE SET cents = EXCLUDED.cents RETURNING batch, cents
```

The writer compares the returned keyed rows to the staged input before it
commits. A mismatch rolls back the transaction. The sink reports a count.
An empty skipped output produces no readable set.

## Manage capture

The adapter for #1030 can call `pipelinesvc.ResultManagement`. Resolve member
and target identities on the server. Supply the environment protection check
for the exact action and digest. All operations require project, environment
and pipeline update access. Configure one set per pipeline and attached
environment. The policy takes effect when a run starts. Pass a nil policy to
disable future capture. Delete a terminal result by exact attempt to remove the rows immediately.
Status returns the policy, state and times without business rows.

Set row and byte caps across all required outputs, up to 500 rows and 512 KiB
of canonical JSON. The default lifetime is seven days. Set 45 days for monthly
comparisons if the installation permits it. The hard limit is 90 days and
the adapter can set a lower ceiling. Changes leave previous expiry times intact.

## Recover and restore

Each output commits with its own receipt. A failed run can leave destination
writes. Retry with the original effect identity and the same pinned inputs.
Core compares the staged projection with the receipt under a destination lock.
For an in-progress claim, the writer can retry only after proving receipt
absence under that lock and rechecking the running attempt. A confirmed
write requires its matching receipt. An uncertain lookup blocks replay.
Never reconstruct
a result from the current business table. Core publishes once in the terminal
run transaction when all required outputs have confirmed receipts.

Keep a current, independent record of deletions by tenant, project, environment,
pipeline and attempt. Before bringing a restored database online, keep workers
and readers stopped. Replay those deletions through the authorized Delete
operation, run retention for all tenants and verify that deleted and expired
sets have empty payloads on every serving replica. If the deletion record is
incomplete, keep capture reads disabled. The daily retention job purges expired
payloads. Monitor job failures and replica lag to meet the 24-hour purge limit.
Destination business data follows the destination owner's retention policy.
