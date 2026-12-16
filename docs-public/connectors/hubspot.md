# HubSpot

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** List and search supported CRM objects, and upsert records by a unique key with explicit property mappings.
- **Beta.** You can [read company changes](#read-company-changes) or [list archived companies](#list-archived-companies). A pipeline can [link a contact to a company or archive a company](#company-actions) by record ID.
- **Limits.** Custom objects require account entitlement. A batch can partially succeed, so reconcile uncertain writes using the same record keys. [#187](https://github.com/Braidplane/braidplane-core/issues/187) describes which batch outcomes an operator needs to distinguish after a failure.
- **Not integrated.** Generic create and delete sink operations.

[Proof](../getting-started/proof.md#demonstrated-alpha-connector-scope) can use
explicitly authorized read-only account and contact-property metadata for a
pipeline assessment. This does not read contact records, verify a successful
write, or authorize pipeline execution.

Read contacts, companies, deals, and discovered custom CRM objects, or upsert
records using stable unique keys. HubSpot exposes CRM operations and property
metadata instead of requiring you to assemble raw HTTP requests.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

## Connect and authenticate

1. Choose HubSpot in your organization’s data sources and name the connection.
2. Choose read-only access for a source or **Write-enabled upsert destination**
   for a sink. HubSpot connections default to read-only.
3. Authorize the Braidplane integration in the intended HubSpot account. OAuth
   creation stays inactive until authorization completes successfully.
4. Test the connection and refresh the CRM schema.

A HubSpot private app token is also supported through the `private_app_token`
credential field. Use one credential mode for the connection; an expired or
revoked OAuth grant does not silently fall back to a stored static token.
Credentials are encrypted and are not returned in API responses.

| Connection field | Required | Meaning |
|---|---|---|
| `timeout_seconds` | No | Request timeout, default 5 seconds, range 1–300 |

### Permissions

Reads require the corresponding `crm.objects.<object>.read` scope; upserts need
both read and write access. Custom objects use `crm.objects.custom.read` and
`crm.objects.custom.write`. Optional permissions may be absent from an otherwise
valid grant. Changing a saved access mode does not elevate provider access:
save the writable mode, then use **Reconnect HubSpot** to request the required
scopes. Token refresh does not add scopes.

## Test and discover

The connection test checks account access. Refresh discovers supported standard
objects and account-specific properties, plus active custom-object schemas.
Use a custom object’s immutable `objectTypeId`, not its display label. Removed
or inaccessible custom objects fail explicitly; saved operations are not
redirected to another object with a similar label.

## Read example

Define a text `email` parameter with a synthetic contact address. Search returns
matching contacts with `hs_object_id`, email, and first name, plus pagination
metadata. It does not create a contact.

```json
{
  "type": "hubspot",
  "object_type": "contacts",
  "operation": "search",
  "properties": [
    "email",
    "firstname"
  ],
  "filter_groups": [
    {
      "filters": [
        {
          "property_name": "email",
          "operator": "EQ",
          "value": "{{email}}"
        }
      ]
    }
  ],
  "limit": 10
}
```

## Read company changes

Use this Beta inline query to copy active companies modified during a specific
period. It needs `crm.objects.companies.read`. The example includes changes at
midnight on May 1 UTC and excludes changes at midnight on May 2.

```yaml
operation_type: hubspot
operation_inline:
  type: hubspot
  object_type: companies
  operation: company_changes
  modified_from: "2026-05-01T00:00:00Z"
  modified_before: "2026-05-02T00:00:00Z"
  properties: [name, domain]
  limit: 100
```

Use RFC 3339 timestamps with at most millisecond precision. Each row includes
`hs_object_id` and `hs_lastmodifieddate`. Use the ID as your destination key.
The query reads every page in ID order. `limit` sets the page size (1–200).
If the search exceeds 100 pages, 10,000 companies or a run limit, narrow the
window. A failed page or inconsistent result count fails the whole read.

HubSpot can index changes late. Overlap adjacent windows and upsert by ID to
catch late arrivals within the overlap. Search shows the latest indexed state
of each active company. It can miss intermediate changes and records that
leave the window during a read. Check archives separately.

### Resume after a successful run

Include `hs_lastmodifieddate` in the output contract as a datetime and
`hs_object_id` as a string. To keep a PostgreSQL table current, remove `modified_before` from the inline
query above. Add this block alongside `operation_inline` in the same query step.

```yaml
incremental:
  checkpoint_kind: watermark
  field: hs_lastmodifieddate
  lookback_window: 5m
```

The first run starts at `modified_from`. Each run stops just before its start
time, rounded down to the millisecond. Once the dependent sinks succeed,
Core saves that cutoff even if the search returned no companies. A failed
read or sink leaves the previous checkpoint in place.

For example, after a successful run that started at 11:00 UTC, the next run
reads from 10:55 UTC or `modified_from`, whichever is later. Use a positive
overlap in whole milliseconds. Upsert by `hs_object_id` so repeated rows update
the same company. An explicit backfill uses its exact bounds without adding
another overlap.

## List archived companies

Use `list_archived` to check which companies HubSpot currently reports as
archived. This Beta read works on a read-only connection with
`crm.objects.companies.read`. It does not change any records.

```json
{
  "type": "hubspot",
  "object_type": "companies",
  "operation": "list_archived",
  "properties": ["name"],
  "limit": 100
}
```

Start without `after`. Pass each page’s `next_cursor` as `after` until
`has_more` is false. If a page fails, retry it with the same cursor.
Start each new scan from the beginning. An archive cursor only locates a
page within a scan.

For a PostgreSQL mirror, match each returned `hs_object_id` to the company
ID and mark that row archived. Keep the active company search separate.
A company missing from search may simply fall outside your filters. A
company missing from the archive may have been restored or permanently
deleted. Check its current state before changing the mirror.

The scan can miss a company archived and restored between reads. It cannot
reconstruct deletion history or guarantee a consistent snapshot while
records change. Tests used a synthetic HubSpot endpoint. Live portal
coverage remains pending.

## Write example

First create `external_customer_id` as a unique HubSpot contact property and
grant access to it. Save this operation for a writable sink with
`idempotency_class: idempotent_with_key`. With upstream
`[{"customer_id":"demo-1","email":"alex@example.com","first_name":"Alex"}]`,
HubSpot creates or updates the record for that stable customer ID. The mapping
is from input field to HubSpot property.

```json
{
  "type": "hubspot",
  "object_type": "contacts",
  "operation": "upsert",
  "id_property": "external_customer_id",
  "property_mapping": {
    "customer_id": "external_customer_id",
    "email": "email",
    "first_name": "firstname"
  },
  "rows": "{{input}}"
}
```

### Partial updates and clears

For a mapped writable property, a missing field, SQL NULL (JSON `null`), an empty
string or a whitespace-only string leaves the current CRM value in place.
Other strings retain their spacing. Numbers and booleans, including zero and
false, are sent as supplied. To clear one property, supply the exact JSON
object `{"$clear":true}` as its input value, for example
`{"customer_id":"demo-1","first_name":{"$clear":true}}`. The connector sends
an empty string for that property. Arrays and other objects fail validation
before the first batch is sent.

Every row must supply a nonblank scalar identity. Missing, NULL, blank and
structured identities fail the entire input before dispatch. The connector
sends the identity separately from the writable properties.

Existing saved mappings pick up these rules on upgrade. Earlier versions
forwarded NULL and empty strings. If a pipeline relied on empty strings to
clear a property, change its upstream row to use the explicit clear object.
A synthetic company sink test verifies the outbound request and stored
properties across two executions. Live HubSpot qualification is pending.

## Operation reference

| Field | Meaning |
|---|---|
| `type` | `hubspot` |
| `object_type` | `contacts`, `companies`, `deals`, or a discovered custom object ID |
| `operation` | `list`, `search`, `upsert`, or the company reads `list_archived` and inline `company_changes` |
| `modified_from`, `modified_before` | Inclusive start and exclusive end for `company_changes`. Omit the end when using a watermark. |
| `properties` | Read projection |
| `query`, `filter_groups`, `sorts` | Search terms, filter groups, and sort expressions |
| `limit` | Page size, 1–200 |
| `after` | Cursor from the preceding page |
| `id_property` | Existing unique property for upsert |
| `property_mapping` | Input-field-to-provider-property mapping, including the identity field |
| `rows` | Object/row array or `{{input}}` for sink input |

Filters use `property_name`, `operator`, and the appropriate `value`,
`high_value`, or `values`. Operators include EQ, NEQ, LT, LTE, GT, GTE, BETWEEN,
IN, NOT_IN, HAS_PROPERTY, NOT_HAS_PROPERTY, and CONTAINS_TOKEN. Values can use
`{{parameter_name}}` placeholders.

## Results, pagination, and replay

Reads return rows with `hs_object_id` and projected properties, plus
`column_names` and `row_count`. For `list`, `list_archived` and `search`, pass
`next_cursor` as `after` when `has_more` is true. Pipeline sources use
`operation_type: hubspot`. A cursor contract can bind
`after: "{{runtime.incremental.lower_bound.cursor}}"` and observe `next_cursor`.

If HubSpot returns a partial page, repeats a record ID within a page or
sends an empty or unchanged next cursor, Core rejects the page. Retry from
the last successful cursor. A page with an empty results list and no next
cursor ends the read.

For `company_changes`, supply a fixed window or use the modification watermark.
Core reads all pages and returns no continuation cursor.

Keyed writes use a saved upsert operation and `idempotent_with_key`. Keys must
come from stable row values, not row order or run IDs. Contacts can use email
only where supported; partial upserts require a custom unique identifier.
Read-only, provider-managed, unknown, and unmapped properties are rejected.
Upsert results show record IDs, created flags and counts. They omit the
submitted property values. Each distinct input key needs a distinct HubSpot
record ID, even across batches in the same step. If HubSpot repeats an ID,
returns mixed results or loses the reply, Core stops sending batches and
leaves the dependent checkpoint unchanged.

The run shows how many inputs earlier batches confirmed, how many were in
the unresolved batch and how many Core never sent. Check each key in the
unresolved batch against HubSpot. If two keys point to the same record,
review the unique property and its mapping before starting another run.

For a delegated pipeline run, a lost acknowledgement stops automatic retry.
An existing unconfirmed effect claim blocks replay of the same write. Use the
stable unique keys to inspect the affected records in HubSpot before recovery.

## Company actions

These Beta actions run only in an inline pipeline sink. Use a writable
connection and check the record IDs in the target HubSpot account. Each
action takes one row. Send IDs as positive decimal strings. Leave out all
other columns.

### Link a contact to a company

Supply `contact_id` and `company_id`. Core requires both
`crm.objects.contacts.write` and `crm.objects.companies.write` for OAuth.
The action requests a default association. HubSpot makes a contact’s only
company primary, so check the contact’s current companies first.

```yaml
- kind: sink
  slug: link-contact
  sink:
    input: selected-pair
    data_source_ref: crm
    operation_type: hubspot
    idempotency_class: unsafe
    operation_inline:
      type: hubspot
      object_type: companies
      operation: associate_contact_company
      rows: "{{input}}"
```

### Archive a company

Supply only `company_id`. Core requires `crm.objects.companies.write` for
OAuth. Check the company and its associated records before running this
step. The action moves the company to HubSpot’s recycle bin.

```yaml
- kind: sink
  slug: archive-company
  sink:
    input: selected-company
    data_source_ref: crm
    operation_type: hubspot
    idempotency_class: unsafe
    operation_inline:
      type: hubspot
      object_type: companies
      operation: archive_company
      rows: "{{input}}"
```

### Check an uncertain result

Core uses `unsafe` for both actions to prevent automatic replay after a
write starts. If the reply is missing or incomplete, inspect the contact’s
companies or search the recycle bin for the exact company ID. A missing
record alone cannot confirm an archive. If you still need the change,
check the input again before starting a new run.

Tests used synthetic records. Live portal permissions and repeated
delivery remain unverified.

## Limits and troubleshooting

- Core does not support custom association labels, merges, permanent deletion,
  schema changes or arbitrary API calls.
- Standard objects beyond contacts, companies, and deals are unsupported.
- File and multipart sink payloads are unsupported.
- Missing-scope errors require checking/re-authorizing the provider grant;
  changing `read_only` alone is insufficient.
- Unsupported custom object: refresh schema and verify account access.
- Upsert validation errors: check unique-property configuration, mappings,
  duplicate input keys, and writable fields.
- Reads may retry transient failures within a bounded deadline. Write rate
  limits, locks, timeouts and provider failures stop the current attempt.
  Check the affected records before you retry an upsert.

See [operation and pipeline basics](connect-a-system.md#use-the-examples) for
where to use these statements, parameters, environment bindings, and replay
safety. Return to the [connector directory](index.md).
