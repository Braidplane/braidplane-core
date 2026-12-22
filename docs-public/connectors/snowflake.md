# Snowflake

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Run parameterized queries, export results to a file and write to an existing table with INSERT or a [keyed MERGE](#merge-rows-by-a-text-key).
- **Limits.** Workload identity federation requires operator setup, customer grants and a saved connection for testing.
- **Not integrated.** Bulk loads with COPY INTO, custom merge clauses and automatic result paging.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

See [streaming modes and limits](streaming.md) for this connector’s SQL-result
streaming operations and operator settings.

## Connection settings

| Field | Required | Meaning |
|---|---|---|
| `account` | Yes | Snowflake account identifier |
| `warehouse` | Yes | Warehouse used for execution |
| `database` | Yes | Database namespace |
| `schema` | Yes | Schema namespace |
| `role` | WIF | Dedicated session role |
| `wif_objects` | WIF | Explicit existing table names and SELECT or INSERT privileges |
| `connect_timeout` | No | Connection timeout |

## Authentication and permissions

Password authentication (`auth_type: password`) is available with a username
and password wherever your Snowflake policy permits it.

For workload identity (`auth_type: workload_identity`), save the connection with
an exact account identifier, a dedicated role, and explicit source `SELECT` or
sink `INSERT` table selections. Use uppercase for ordinary unquoted Snowflake
object names. Enter names without SQL quoting or qualification; dots and spaces are treated
as part of the exact identifier. Wildcards and future grants are unavailable.

Braidplane provisions the identity automatically. The saved connection stays
inactive until verification. Open the onboarding panel, review its public issuer,
connection-specific subject, account-specific audience, and generated SQL script.
Your Snowflake administrator performs the one external setup action: run that
script in the configured account. Braidplane never requests administrator
credentials or runs administrative SQL.

After identity readiness, select **Verify**. Failures distinguish identity
provisioning, Snowflake trust, role/warehouse usage, and selected table grants.
Use **Retry status** to refresh provisioning. Changing the configuration requires
another Verify. The script preserves existing users and grants on rerun; review
any existing-name conflicts, and use a dedicated role without broader privileges.

**Disable identity** revokes access for new logins. Your Snowflake administrator
must terminate already-open sessions for immediate access removal. **Enable
identity** provisions again and requires another successful Verify.

Each saved connection has its own subject. Account identifiers must be lowercase
letters, digits, hyphens, and dots, not URLs or `snowflakecomputing.com` hostnames.
An unsaved draft cannot use WIF. Tokens and token-file paths are never customer
inputs. OAuth and key-pair JWT remain unavailable.

Use a source role with warehouse usage and read access only to the selected
schemas/tables. Set `read_only: true`. Use a separate writable connection with
only the destination privileges your statement needs. Credentials are encrypted at rest and
are not returned in API responses.

## Test and discover

Customer WIF verification authenticates and checks the selected direct role and
table grants without writing test rows. It does not validate every query or row
policy; run your intended read or append after activation. Password tests ping
the configured session. Refresh reads
visible column metadata and exposes tables as `schema.table`. Missing metadata
usually requires checking the selected role, database, and schema visibility.

Delegated refresh supports public `snowflakecomputing.com` accounts whose catalog
fits in one inline result. Set `SNOWFLAKE_DISABLE_PLATFORM_DETECTION=true` in the
process that runs the connector before it starts. That process needs access to
Snowflake's public certificate status cache to verify certificates before login.

On the same public accounts, a delegated saved query can return inline rows
from an ordinary table in the saved database and schema. Use a `SELECT` with
column projection, scalar filters or named parameters, ordering and a limit.
The saved role needs visibility into the table metadata and permission to read
the table.

## Read example

Create or choose a `PUBLIC.CUSTOMERS` table containing `ID` and `EMAIL`. Define
an integer `customer_id` parameter. A matching record returns one row;
unquoted Snowflake identifiers normally appear in uppercase.

```json
{
  "type": "snowflake",
  "sql": "SELECT ID, EMAIL FROM PUBLIC.CUSTOMERS WHERE ID = {{customer_id}}"
}
```

## Write example

Create `PUBLIC.CUSTOMER_EXPORT` with compatible columns. Save this as a pipeline
sink receiving rows with `ID` and `EMAIL`. The operation appends those rows.
Select a ledger-backed replay policy or the `unsafe` classification, which
refuses replay after an attempt is claimed.

```json
{
  "type": "snowflake",
  "sql": "INSERT INTO PUBLIC.CUSTOMER_EXPORT (ID, EMAIL) SELECT ID, EMAIL FROM input"
}
```

## Merge rows by a text key

Use this form when a single pipeline owns a table and each input row
contains every column. For example, create `PUBLIC.CUSTOMERS` with two
`VARCHAR` columns, `ID` and `EMAIL`. Use the default case-sensitive
comparison for the key. Give the sink role `INSERT` and `UPDATE` on that
table, plus access to the warehouse, database and schema. The generated
workload identity setup only covers `INSERT` for sinks. Its verification
doesn't check `UPDATE`.

Check that each existing ID appears once. A [primary key on a standard
Snowflake table](https://docs.snowflake.com/en/sql-reference/constraints-overview)
doesn't enforce uniqueness. Keep other writers off this table.

Save the following SQL as the sink statement.

```sql
MERGE INTO PUBLIC.CUSTOMERS AS dst
USING (SELECT * FROM input) AS src
ON dst."ID" = src."ID"
WHEN MATCHED THEN UPDATE ALL BY NAME
WHEN NOT MATCHED THEN INSERT ALL BY NAME
```

Keep the aliases and both clauses as shown. You can change the table name
and the quoted key on both sides. Use simple identifiers with letters,
digits and underscores, starting with a letter or underscore. Column names
must match the target exactly, including case. Send text in every field.
Core rejects missing fields, nulls and blank or duplicate input keys before
sending the merge. [Snowflake matches columns by name](https://docs.snowflake.com/en/sql-reference/sql/merge).
Rows absent from the batch stay in the table.

Core expects the inserted and updated counts to add up to the number of input
rows. A missing or inconsistent receipt leaves the outcome uncertain. Compare
the destination keys and values with the batch before retrying. Repeating the
same rows can write them again, and an older batch can overwrite newer edits.
Use the same replay policies as for appends. Live warehouse verification is
pending.

## Operation reference and pipeline behavior

The statement fields are `type: snowflake` and `sql`. Pipeline steps use
`operation_type: snowflake`. Values use `{{parameter_name}}` placeholders;
identifiers cannot be parameterized. An INSERT sink reads upstream rows through
`input`, which Braidplane supplies between the INSERT target and SELECT.

Core checks the inserted-row count that Snowflake returns. Zero is valid
when the SELECT filters out every row. If the count is missing or invalid,
Core cannot confirm the append. Check the destination against the input
before starting another run. Repeating an append can create duplicate rows.

Watermark source contracts can bind
`{{runtime.incremental.lower_bound.value}}` and
`{{runtime.incremental.upper_bound.value}}`. The SQL must filter on those bounds
and return the configured field, including handling an empty first checkpoint.

An ordinary run has no upper bound. If no rows match, the watermark stays
where it was. For a backfill, use both bounds in your SQL. Core records
the supplied end for that run even when Snowflake returns no rows. The
backfill leaves the regular watermark alone.

Before you retry a backfill, check the destination for rows from the
failed attempt. Reusing the bounds repeats the time range. It cannot
freeze the source table. An append can duplicate earlier writes, and a
merge can replace newer values with older ones.

## Limits and troubleshooting

- No staged loads, `COPY INTO`, Snowpipe, DDL/schema management,
  custom merge clauses, or public result pagination.
- PrivateLink/custom endpoint routing is not exposed. Workload identity is
  deployment-dependent, not automatically available to every organization.
- Authentication failure: verify the selected authentication mode and account.
  A workload-identity error may require coordinated deployment setup.
- Execution failure: check warehouse availability, role privileges, identifier
  casing, table existence, and upstream column types.
- Execution time, row and payload limits apply to each operation. INSERT sinks
  require write privileges on the selected table.
- If you only need a total, compute it in one statement. To match the
  rows you display, sum those rows from one complete result.
- Separate queries can see different data. For batches, order by immutable,
  non-null columns ending in a unique key. Start each query after the last
  successful batch’s final sort values. A failed or cancelled query
  gives you no new starting point.
- For a larger finite result, use a single [SQL file export](streaming.md#sql-exports).
  Core does not expose a handle to resume a result. Rerunning the query can
  return different rows if the table has changed. [Snowflake paging tests](https://github.com/Braidplane/braidplane-core/issues/249)
  still need an authorized account.

See [operation and pipeline basics](connect-a-system.md#use-the-examples) for
where to use these statements, parameters, environment bindings, and replay
safety. Return to the [connector directory](index.md).

Run the generated SQL as one complete block in a Snowsight worksheet. The administrator needs authority to create the user, role, and schema-scoped authentication policy, and issue the selected grants. Inspecting an existing service user requires user `MONITOR` and visibility of its type through user `OWNERSHIP` or account `MANAGE GRANTS`. Assigning the policy separately requires `APPLY AUTHENTICATION POLICY` on the user or account; `MANAGE GRANTS` alone does not authorize that assignment. See [Snowflake authentication-policy privileges](https://docs.snowflake.com/en/user-guide/authentication-policies). Before assigning its authentication policy or role, the block checks an existing user against the exact service type, issuer, subject, and audience; a conflict stops the block without changing that user. Existing roles and policies are preserved.
