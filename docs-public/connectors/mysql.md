# MySQL

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Parameterized SQL reads, query exports to a file, and database-native inserts, updates and upserts.
- **Limits.** Your query must apply the incremental watermark. A repeated write needs a key and SQL that handle a repeated input safely.
- **Not integrated.** Automatic result paging and [binlog change capture](https://github.com/Braidplane/braidplane-core/issues/545).

[Use a keyset query](streaming.md#read-postgresql-or-mysql-rows-in-batches) to read one batch at a time.
Each query reads current data. For InnoDB, a [file export](streaming.md#sql-exports) keeps one read view.
[Why Core deferred automatic paging](https://github.com/Braidplane/braidplane-core/issues/249#issuecomment-7543289246)

Read relational data with parameterized SQL and write pipeline output using
explicit inserts, updates, or database-native upserts. Sources return rows that
can feed SQL transforms; destinations use the database SQL dialect.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

See [streaming modes and limits](streaming.md) for this connector’s SQL-result
streaming operations and operator settings.

## Connection settings

| Field | Required | Type | Default | Notes |
|---|:---:|---|---|---|
| `host` | yes | string | — | Hostname or IP of the MySQL server |
| `port` | yes | integer | 3306 | 1–65535 |
| `database` | yes | string | — | Database name |
| `connect_timeout` | no | integer | 5 | Connection timeout in seconds (1–300) |
| `allow_private_hosts` | no | boolean | `false` | Requires private host access to be enabled for the deployment; hosted/default deployments reject `true` |

## Authentication and permissions

| Field | Required | Notes |
|---|:---:|---|
| `username` | yes | Database user |
| `password` | yes | Database password |

Credentials belong in the connection, never in an operation statement. They are
encrypted at rest and are not returned in API responses. Hosted/default
deployments block loopback and private network endpoints; your laptop’s
`localhost` is not the hosted worker’s network.

Use a dedicated source identity with access only to the required tables or
views. Set `read_only: true` for reads. Braidplane checks the statement and
executes it in a native read-only transaction; provider privileges remain an
independent boundary. Use a separately scoped writable connection for sinks.

For a source, set `read_only: true` and use a dedicated MySQL account with
`SELECT` on only the required schemas, tables, or views. Do not grant write,
DDL, `FILE`, `EXECUTE`, administrative, or global privileges unless a separate
destination workflow explicitly requires them.

## Test and discover

Test the connection, save it, and refresh schema metadata. Discovery reads
`information_schema` for visible tables and columns. A failed refresh does not
invalidate an otherwise usable connection. Check database/schema permissions
when the test succeeds but expected tables are missing.

## Read example

Assume `customers` contains `id=1, email=alex@example.com`. Define an integer
parameter named `customer_id` with value `1`. This statement returns one row
with `id` and `email`; an unmatched ID returns no rows.

```json
{
  "type": "mysql",
  "sql": "SELECT id, email FROM customers WHERE id = {{customer_id}}"
}
```

## Write example

Create the destination table `customer_export` with compatible `id` and `email`
columns first. Save this as a sink operation. With upstream rows
`[{"id":1,"email":"alex@example.com"}]`, it inserts that row. The `input` relation
is supplied by the pipeline; this example is not a standalone database script.
An append can duplicate rows on replay: choose the sink replay policy before
running it.

```json
{
  "type": "mysql",
  "sql": "INSERT INTO customer_export (id, email) SELECT id, email FROM input"
}
```

## Operation reference

| Field | Meaning |
|---|---|
| `type` | `mysql` for saved/API statements; pipeline `operation_type` remains `sql` |
| `sql` | SQL text in the target database dialect |

Use `{{parameter_name}}` for values and declare their types in the saved query.
Do not quote or interpolate placeholders yourself. Table and column names must
be authored as SQL identifiers, not supplied as value parameters.

## Pipeline behavior

Use `operation_type: sql`. Reads emit rows. SQL sinks can refer to upstream
rows through `FROM input` or `JOIN input`. Structured JSON objects/arrays and
headered CSV can also be normalized into this relation; CSV values remain
strings. Do not assume scalar JSON, malformed CSV, or raw file bytes become
SQL rows. Cast fields explicitly when the destination requires different types.

Watermark sources must return the chosen field and apply checkpoint bounds in
the SQL predicate. The runtime values are
`{{runtime.incremental.lower_bound.value}}` and
`{{runtime.incremental.upper_bound.value}}`. Handle an empty initial checkpoint
in the query and configure the watermark contract; a placeholder alone does
not enable incremental execution. Positive lookback windows can overlap reads
for late-arriving records. This is not CDC.

## Results, limitations, and troubleshooting

- Query results include `column_names`, `rows`, and `row_count`. `last_insert_id` is available for supported inserts.
- To read rows in batches, [save a bounded keyset query](streaming.md#read-postgresql-or-mysql-rows-in-batches).
  Each execution has row, time, and payload limits.
- Authentication failures: verify the database and dedicated account. Missing
  tables: refresh metadata and check schema permissions.
- Rejected writes: check `read_only`, provider write grants, destination column
  types, and the selected operation.
- If retained recovery stays blocked after a failed write, confirm the original
  write has finished. Check the destination by key and include any tables its
  triggers can change. A constraint failure can leave the target empty while
  an audit table still contains new rows. Even if both tables are empty,
  the write can [consume generated IDs](https://github.com/Braidplane/braidplane-core/issues/603#issuecomment-7722714272).
  Check for gaps if another system relies on those IDs. If your account
  [cannot see all triggers](https://github.com/Braidplane/braidplane-core/issues/603#issuecomment-7723311469),
  ask the database owner to check their effects. Keep recovery blocked until
  you can account for the changes and establish that a new run is safe.
  [MySQL rollback evidence](https://github.com/Braidplane/braidplane-core/issues/603#issuecomment-7547093654)
- Read-only MySQL statements reject backslash-escaped string literals. Use
  standard doubled quotes for literal escaping.


See [operation and pipeline basics](connect-a-system.md#use-the-examples) for
where to use these statements, parameters, environment bindings, and replay
safety. Return to the [connector directory](index.md).
