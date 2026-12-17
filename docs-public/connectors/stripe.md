# Read revenue data from Stripe

## Integration status

**Preview.** [Maturity and provider evidence](support-levels.md#evidence-record)

- **Available.** Read customers, subscriptions, invoices and PaymentIntents using Stripe Apps OAuth or a restricted key.
- **Limits.** Reads return one page by default. An invoice read can finish a fixed creation window within a page cap. Both credential methods still need verification against a Stripe account. [#245](https://github.com/Braidplane/braidplane-core/issues/245)
- **Not integrated.** Writes to Stripe.

Use Stripe as a pipeline source to join customers, subscriptions, invoices and payments to CRM or warehouse rows. Payments are Stripe PaymentIntents. They can include unsuccessful or incomplete attempts. Use the status and amount received when reconciling revenue. This connector only reads records.

## Connect an account

Choose **Stripe** in your organization's data sources and select test or live mode. Use separate connections for each account and mode.
The mode sets which Stripe data the connection can read. The [invoice sync check](https://github.com/Braidplane/braidplane-core/issues/543#issuecomment-7803615606)
used a synthetic restricted key and a local Stripe fixture. It covered
backfill, payment of an older invoice, a new invoice, draft deletion and
recovery after a failed PostgreSQL write.

**Connect with Stripe** opens Stripe's consent screen when the deployment has an OAuth app configured for the selected mode. Select the account, review the app's read permissions, and approve the installation. Braidplane stores the grant for that organization's source and refreshes it for subsequent reads. Disconnecting in Braidplane stops this source from using the grant. To remove the app’s access to the Stripe account, uninstall it in the Stripe Dashboard. To restore access, reconnect the account. For CLI setup, run `braidplane data-source provider onboard stripe --name Revenue --stripe-mode test` and open the returned authorization URL.

**Restricted API key** works independently of the deployment's OAuth app. Enter a restricted API key issued by the Stripe account you want to read. Give it read access to Customers, Subscriptions, Invoices and PaymentIntents. Test mode requires an `rk_test_` key and live mode requires an `rk_live_` key. The connector connects directly to the key's account. It accepts no connected-account override.

Test the connection, save it, then refresh the schema. The connection test lists one customer. Each subsequent read also requires permission for its selected resource. Schema refresh describes the fixed fields below. To recover from an expired or revoked key, replace the stored credential with a restricted key from the same account and mode and test again.

For CLI setup with a restricted key, put the key in a private file beside this connection JSON. The CLI resolves `api_key_file` locally. The API accepts the resolved value in `credentials.api_key`.

```json
{
  "type": "stripe",
  "name": "Stripe test revenue",
  "slug": "stripe-revenue",
  "config": {"mode": "test"},
  "credentials": {"api_key_file": "restricted-key.txt"}
}
```

Run `braidplane data-source test --file connection.json`, then `braidplane data-source create --file connection.json` in the intended organization.

## Read a page

Save this statement as a query, or use it inline in a pipeline query step with `operation_type: stripe`.

```json
{
  "type": "stripe",
  "operation": "list",
  "object_type": "invoices",
  "limit": 50
}
```

Each row contains `id`, `created` (Unix seconds) and `livemode`. Monetary amounts are integers in the currency's smallest unit.

| Object type | Additional columns |
|---|---|
| `customers` | `name`, `email`, `currency` |
| `subscriptions` | `customer`, `status`, `currency`, `cancel_at_period_end` |
| `invoices` | `customer`, `status`, `currency`, `amount_due`, `amount_paid`, `amount_remaining` |
| `payments` | `customer`, `status`, `currency`, `amount`, `amount_received` |

By default, reads return one page in Stripe's list order, newest first. Set `limit` from 1 to 100 (default 100). When `has_more` is true, pass `next_cursor` as `starting_after` on the next read of the same object type. For a reusable saved query, set `"starting_after": "{{cursor}}"` and declare a string parameter named `cursor`. Pass an empty string for the first page.

## Read invoice changes

Use `invoice_changes` in an inline pipeline query to pick up payments on older
invoices and deletions of drafts. The connection needs Events and Invoices
read permissions. For Stripe Apps, check `event_read` and `invoice_read`.
Testing the connection only checks access to Customers.

```yaml
operation_type: stripe
operation_inline:
  type: stripe
  operation: invoice_changes
  object_type: invoices
  events:
    from: "{{from}}"
    before: "{{before}}"
  max_pages: 5
```

Supply whole-second RFC 3339 timestamps for the two text parameters.
Choose a period within [Stripe’s 30-day event history](https://docs.stripe.com/api/events/list).
The read includes events at `from` and stops before `before`. Set `max_pages`
from 1 to 100. Each page holds up to 100 events. Omit `limit`, `created` and
`starting_after`.

Core looks for invoice creation, updates, finalization and payment events,
including payments recorded outside Stripe. It also checks for invoices sent,
voided, marked uncollectible or deleted. It skips due-date reminders, requests
for an external payment attempt and upcoming previews without an invoice ID.
See [Stripe’s event definitions](https://docs.stripe.com/api/events/types).

Each changed invoice produces one row. Match it to PostgreSQL by `id`.
The `event_created` timestamp is the latest matching event time in the window.
The invoice’s own `created` field still gives its original creation time.

- With `deleted: false`, upsert the invoice fields listed above. Core fetches
  the current invoice once, so the row can include changes after the cutoff.
- With `deleted: true`, mark the matching draft as deleted. Only
  `invoice.deleted` produces this row. It carries the ID, mode and event time. The other
  invoice fields are null.

This PostgreSQL sink keeps one row per invoice. Give `invoices` a text primary
key on `id`, a nullable `bigint` column for `amount_paid`, a non-null Boolean
`deleted` column and a nullable `timestamptz` column for `event_created`.
For the initial creation backfill, set `deleted` to false and leave
`event_created` null.

```sql
INSERT INTO invoices AS dest (id, amount_paid, deleted, event_created)
SELECT id, amount_paid::bigint, deleted, event_created::timestamptz FROM input
ON CONFLICT (id) DO UPDATE
SET amount_paid = EXCLUDED.amount_paid, deleted = EXCLUDED.deleted,
    event_created = EXCLUDED.event_created
WHERE NOT dest.deleted
  AND (EXCLUDED.deleted OR dest.event_created IS NULL
       OR EXCLUDED.event_created > dest.event_created)
```

The example keeps a deletion marker so a replay cannot restore a deleted
draft. It ignores older payment events. Two updates can share the same
second, and the event time alone cannot order them. For a tie, the query
keeps the first stored value. Reconcile conflicting values against the
current invoice in Stripe. Keep each table within one account and mode.

A missing invoice, a permission error or a failed page stops the entire read.
After a transient failure, retry the same window. If Stripe deleted a draft
after the cutoff, extend the window to include its deletion event. A missing
invoice alone cannot confirm deletion. If the window has expired,
reconcile the destination against Stripe, including draft deletions, before
starting a new window. An invoice list alone cannot recover lost deletion events.

### Resume invoice changes

Before starting the creation backfill, record a UTC time in whole seconds.
Once the backfill succeeds, use that time to seed a separate pipeline for
invoice changes. This lets Core read payments and deletions that occurred during the backfill.
Keep both reads on the same Stripe account and mode. Finish the handoff
while the seed and its overlap are still within the 30-day event history.
Core rejects future seeds and seeds whose overlap reaches that limit. Leave
enough time for the first run to finish before the history expires.

Use these fields in the change pipeline’s query step. Include `event_created`
as a required datetime and `id` as a required string in the output contract.
Allow nulls for the invoice fields that a deletion leaves empty. Set the
PostgreSQL sink to upsert by invoice ID and handle deleted drafts as shown above.

```yaml
operation_type: stripe
operation_inline:
  type: stripe
  operation: invoice_changes
  object_type: invoices
  events:
    from: "{{runtime.incremental.lower_bound.value}}"
    before: "{{runtime.incremental.upper_bound.value}}"
  max_pages: 5
incremental:
  checkpoint_kind: watermark
  field: event_created
  lookback_window: 5m
output_contract:
  representation: rows
  fields:
    - {name: id, type: string, required: true}
    - {name: event_created, type: datetime, required: true}
    - {name: deleted, type: boolean, required: true}
    - {name: amount_paid, type: integer, required: true, nullable: true}
```

Use the same contract for the sink input. A deleted draft has an
`amount_paid` field with a null value. Making the field optional alone
still rejects that row.

For a pipeline named `invoice-sync` with one incremental step named
`read-changes`, replace `START_UTC` with the time you recorded.

```bash
braidplane pipeline bootstrap invoice-sync --environment dev \
  --request-slug seed-invoices \
  --seeds-json '{"read-changes":{"value":"START_UTC"}}'
```

Each ordinary run starts five minutes before the last committed cutoff and
stops just before the run’s start time in whole seconds. A successful empty
read advances the cutoff. A failed read or sink leaves the prior checkpoint
in place. A retained window already includes its overlap.

The event time controls progress. The invoice’s `created` field can be years
older. Keep runs sequential and reconcile gaps longer than the overlap.
Bootstrap only sets the first checkpoint. If the event history expires, use
a fresh pipeline after reconciliation.

## Read a fixed invoice window

Set `created` to bound the invoice creation time. Use whole-second
RFC 3339 timestamps or text query parameters. `from` includes the given second
and `before` excludes it. Add `max_pages` to follow Stripe's cursor inside that
window and return the collected rows together. Use a page cap from 1 to 100
and leave `starting_after` empty.

```json
{
  "type": "stripe",
  "object_type": "invoices",
  "max_pages": 5,
  "created": {
    "from": "2026-01-01T00:00:00Z",
    "before": "2026-02-01T00:00:00Z"
  }
}
```

A bounded read returns rows only after the last page succeeds. A zero amount
is valid. If Stripe omits the currency or any of the three amounts, Core
returns no rows and reports an error. Check the invoice in Stripe before
retrying the same window. An invoice can have a null status.

Use a smaller window if the read exceeds the page, row, byte or time limit.
After a rate limit, wait before retrying. A new read starts the window again.

### Run a bounded invoice backfill

In the pipeline query step, set `incremental.checkpoint_kind: watermark` and
`incremental.field: created`. Leave `lookback_window` empty. In the Stripe
operation, set `max_pages` and bind both creation bounds to the backfill request.

```json
{
  "type": "stripe",
  "object_type": "invoices",
  "max_pages": 5,
  "created": {
    "from": "{{runtime.incremental.lower_bound.value}}",
    "before": "{{runtime.incremental.upper_bound.value}}"
  }
}
```

Named query parameters can supply the bounds if they resolve to the requested
window. Core rejects a different range before it contacts Stripe.

Deploy the pipeline with a replay-safe destination, such as a PostgreSQL
upsert keyed by invoice ID. Pass the window in `--backfill-json`. In this
example, `read-invoices` is the Stripe step slug.

```bash
braidplane pipeline run start sync-invoices --run-slug invoices-january \
  --backfill-json '{"source_windows":{"read-invoices":{
    "lower_bound":{"value":"2026-01-01T00:00:00Z"},
    "upper_bound":{"value":"2026-02-01T00:00:00Z"}
  }}}'
braidplane pipeline run watch invoices-january
```

Each run handles one window and leaves the normal checkpoint unchanged. For
the next window, use the previous upper bound as the new lower bound.

If the Stripe read fails before Core saves the rows, start a new run for the
same window after fixing the cause. If Core saved the rows and reports the
write can be replayed safely, fix the cause and recover the original run.
Recovery uses the saved rows. When Core reports an unconfirmed write, inspect
the destination before starting another run. Core blocks retained recovery for
an unconfirmed write.

```bash
braidplane pipeline run recover invoices-january
braidplane pipeline run list sync-invoices --mode backfill \
  --backfill-series-slug invoices-january
```

### Resume an invoice backfill across windows

Use a series when one run would exceed `max_pages`. Choose a window small
enough for the busiest part of the range. Core saves the range and window
size with the run. You start each window when you're ready.

For example, split January into seven-day windows. The last window covers
January 29 through January 31. Use UTC timestamps with whole seconds and
choose a size that gives 2 to 10,000 windows. The pipeline must have one
incremental source. Omit runtime input and use a run slug of at most 88 characters.

```bash
braidplane pipeline run start sync-invoices --run-slug january-weeks \
  --backfill-json '{"source_windows":{"read-invoices":{"time_series":{
    "start":"2026-01-01T00:00:00Z",
    "end":"2026-02-01T00:00:00Z",
    "window_seconds":604800
  }}}}'
braidplane pipeline run watch january-weeks
```

After the first run succeeds, pass its slug to start the next window.
If you recovered a failed write, use the successful recovery's slug instead.

```bash
braidplane pipeline run start sync-invoices \
  --backfill-json '{"source_windows":{"read-invoices":{"after_run_slug":"january-weeks"}}}'
braidplane pipeline run watch january-weeks-part-2
braidplane pipeline run list sync-invoices --mode backfill \
  --backfill-series-slug january-weeks
```

Repeat with the latest successful run until the series ends. If you lose
the response, check the list before retrying. Repeating the same request
returns a conflict if Core already queued that window.

Keep the deployment, source and credential revision unchanged. If any of
them changes or a read fails before Core saves the rows, check the account
and destination. Start a new series at the first unfinished window, or use
a single bounded run if only one window remains.

A cursor continues an older page. Use a separate [event window](#read-invoice-changes)
to reconcile later status changes and draft deletions. Supply both bounds for
a fixed window or [seed an event watermark](#resume-invoice-changes) for ongoing runs.

Canceled subscriptions are included. Canceling a run cancels the in-flight request.
