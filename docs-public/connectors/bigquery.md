# BigQuery

Before running a saved read or deploying a report, [review Google data sharing](google-workflow-use.md).

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Run query jobs, stream SELECT results into a pipeline file and append rows with `insert_rows`.
- **Limits.** Result pages are fetched within the query limits. A successful query requires the appropriate IAM grants and a billing project.
- **Not integrated.** Bulk load jobs and native merge or upsert helpers. [#54](https://github.com/Braidplane/braidplane-core/issues/54) evaluates these warehouse operations.

[Proof](../getting-started/proof.md#demonstrated-alpha-connector-scope) can use
explicitly authorized read-only metadata for one selected table. These
observations do not read rows, start query jobs, insert data, or establish
BigQuery write permission.

Run GoogleSQL query jobs and append rows to existing BigQuery tables. Both
pipeline sources and sinks use rows; dataset/table metadata supports schema
discovery and contract authoring.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

See [streaming modes and limits](streaming.md) for this connector’s SQL-result
streaming operations and operator settings.

## Refreshing schema metadata

Refresh the schema after you reconnect, change connection settings or switch
access modes. Braidplane checks the saved connection and credential on each
cache read. It shows table and column names for up to 24 hours after import.
If the connection changes during an import, start a new import.

A successful replacement clears the previous snapshot immediately. Scheduled
retention removes expired snapshots on its next successful run for the
organization. After upgrading to the new cache format, refresh the schema once
to populate it.

## Connection settings

| Field | Required | Type | Default | Notes |
|---|:---:|---|---|---|
| `project_id` | yes | string | none | BigQuery project used for jobs, dataset discovery, and writes |
| `location` | no | string | provider default | Job location, such as `US` or `EU`; set it for regional or multi-regional datasets so jobs and paged result reads stay in the same location |
| `default_dataset` | no | string | none | Optional BigQuery dataset namespace used when an operation omits `dataset` |
| `timeout_seconds` | no | integer | 5 | Request/job timeout in seconds, capped by configured execution limits |
| `maximum_bytes_billed` | no | integer | configured limit | BigQuery-native `maximumBytesBilled` query cost guard, capped by configured execution limits |

## Authentication and permissions

| Field | Required | Notes |
|---|:---:|---|
| Google connection | yes in the UI | Authorize through **Connect with Google** with an account that has the required BigQuery access |

Credentials belong in the connection, never in an operation statement. They are
encrypted at rest and are not returned in API responses. Hosted/default
deployments block loopback and private network endpoints; your laptop’s
`localhost` is not the hosted worker’s network.

In the UI, enter the project ID and selected dataset, choose read-only or
write-enabled access, then select **Connect with Google**. Google IAM remains
the provider boundary. For source access, use BigQuery Job User on the execution
project and Data Viewer scoped to the required tables or views. Avoid write
permissions and unreviewed routines. `read_only: true` restricts operations in
Braidplane. Use a separate destination identity with only the needed table
append permissions.

Advanced API and CLI connections can use static service-account credentials.
Keep those credentials out of operation statements and source control.

## Google access and scheduled runs

Braidplane verifies your Google account and email. Choose the access your
workflow needs before you connect.

- **Read-only source** requests `bigquery.readonly` to inspect datasets and
  tables, run read queries and retrieve results. This is the default.
- **Write-enabled destination** requests `bigquery` to also append rows and
  run queries that change data. Google IAM still limits what you can do.

An older read-only source may still have full Google access. Braidplane
blocks writes on that source. Choose **Reconnect Google** in **Settings**
to request the narrower grant. Reconnecting and refreshing keep the saved
access mode.

To enable writes on an active read-only Google connection, open **Settings**
and choose **Review write access**. You need permission to read and update
the connection. Choose **Enable writes with Google** and approve full
BigQuery access using the same Google account. Choose **Keep read-only**
to go back without contacting Google.

Braidplane checks the new grant before switching the connection to write
mode. If you cancel, decline, choose another account or the check fails,
the saved grant stays in place. If someone edits the connection during
consent, review the latest settings and try again. The connection check
doesn’t write a test row. Check Google IAM for the tables you plan to change.

Queries can incur charges. Set `maximum_bytes_billed` to limit the cost of
a query. If a file export fails, Braidplane stops reading and discards the
partial result. Read-only exports ask Google to enforce a
[job timeout](https://docs.cloud.google.com/bigquery/docs/reference/rest/v2/jobs/query).
The job may continue and incur charges. Check its status in BigQuery before
you retry.

Braidplane stores your account details and an encrypted authorization grant.
It uses that grant to read dataset and table metadata and run jobs while
you’re signed out. Results can appear in run history and reach destinations
you configure. Revoking Google access doesn’t erase those copies. Ask your
instance administrator about retention and deletion.

Braidplane refreshes access automatically while the grant is valid.
If the Google app is in [Testing](https://support.google.com/cloud/answer/15549945?hl=en)
when you connect, the grant expires seven days after consent. If access
expires or you revoke it, open the data source’s **Settings**, choose
**Reconnect Google** and then **Recheck access**. Signing in to Braidplane
again won’t renew a connector grant.

The seven-day limit doesn’t apply to service accounts. **Switch to OAuth**
replaces the service account for this connection. Check the permissions of
the new Google account before switching, including those needed by scheduled
pipelines.

## Test and discover

The connection test reads metadata for the selected dataset. Refresh discovers
its tables and fields, naming tables as `dataset.table`. A successful metadata
read uses metadata permissions; appends need write permissions. Use the correct dataset location for
both discovery and query jobs.

## Read example

Replace `example_project.analytics.customers` with an existing table containing
`id` and `email`. Define an integer `customer_id` parameter. A matching ID returns
that customer as one row. Table names are authored identifiers, not parameters.

```json
{
  "type": "bigquery",
  "operation": "query",
  "sql": "SELECT id, email FROM `example_project.analytics.customers` WHERE id = {{customer_id}}"
}
```

## Write example

Create `analytics.customer_export` with compatible columns first. Save this
operation as a pipeline sink. Upstream rows such as
`[{"id":1,"email":"alex@example.com"}]` are appended to that table. An append
without an appropriate replay policy can duplicate rows.
If the append reply is lost, compare the destination rows with the input before
retrying.

```json
{
  "type": "bigquery",
  "operation": "insert_rows",
  "dataset": "analytics",
  "table": "customer_export",
  "rows": "{{input}}"
}
```

## Operation reference

| Field | Meaning |
|---|---|
| `type` | `bigquery` |
| `operation` | `query` or `insert_rows`; set it explicitly |
| `sql` | GoogleSQL for `query` |
| `timeout_seconds` | Optional narrower timeout, 1 to 300 seconds |
| `maximum_bytes_billed` | Optional narrower provider bytes-processed cost cap |
| `dataset` | Write dataset, or the configured default dataset |
| `table` | Existing write target table |
| `rows` | Object/row array, or `{{input}}` for a pipeline sink |
| `insert_id_prefix` | Optional prefix for best-effort provider duplicate suppression |

`{{name}}` placeholders are bound as named parameters. Supported scalar
parameter types include text, integer, boolean, date, and UUID. Identifiers
cannot be supplied as value parameters. `insert_id_prefix` alone does not
guarantee exactly-once writes.

## Results and pipeline behavior

Use `operation_type: bigquery`. Query results return rows; provider pages are
fetched internally until completion or a configured limit. Watermark sources
must apply checkpoint filters and return the watermark field. Bind
`{{runtime.incremental.lower_bound.value}}` and
`{{runtime.incremental.upper_bound.value}}` as query parameters. Cast the
text bounds to the type you compare in SQL.

| BigQuery value | Result value |
|---|---|
| STRING, date/time types, GEOGRAPHY | String |
| INT64 / FLOAT64 / BOOL | Integer / number / boolean |
| NUMERIC, BIGNUMERIC | String preserving precision |
| JSON | Parsed JSON when valid |
| BYTES | Base64 string |
| RECORD, repeated fields | Object or array |

Sinks accept rows natively; JSON and CSV require normalization into row objects.
File and multipart payloads are unsupported. Required fields are non-nullable;
nested schema flattening is not available.

### Retry a watermark window

An ordinary run has no upper bound. The first run can also have no lower
bound. Handle both cases in SQL. If the query returns no rows, Core keeps
the previous watermark. A quiet run does not prove that you have read
every change through the current time.

For a backfill, supply both bounds and filter on them in SQL. For example,
to copy an hour of orders, include 10:00 UTC and exclude 11:00 UTC. Start
the next window at 11:00 UTC. Core records the supplied end even if the
query returns no rows. The backfill leaves the regular watermark alone.

After an interruption, check which keys reached the destination before
repeating the same bounds. The source rows can change between attempts.
An append can duplicate earlier writes.

## Limits and troubleshooting

- No public continuation tokens, resumable partial results, load jobs, BigQuery extract jobs,
  table creation, schema evolution, or merge/upsert helpers.
- The bytes-billed cap controls provider query cost; row and response-size caps
  are separate. Operation limits cannot enlarge deployment limits.
- Authentication/access errors: check the service account, execution project,
  dataset visibility, and table-specific permissions.
- Location errors: match the dataset region. Limit errors: narrow the query or
  select fewer fields rather than expecting unrestricted pagination.
- Missing or incompatible target columns: prepare the table and explicit field
  mapping before inserting.

See [operation and pipeline basics](connect-a-system.md#use-the-examples) for
where to use these statements, parameters, environment bindings, and replay
safety. Return to the [connector directory](index.md).
