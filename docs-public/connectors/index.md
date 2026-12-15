# Connectors

Choose a connector by starting with the system that owns the records and the
business action you need next: read, reshape, update, or deliver a file. You
do not need to provision any of these systems to explore the documentation.

All connectors below support pipeline reads. Stripe is source-only. Actual access
depends on the configured connection, provider permissions, and operation.
Each data-source guide opens with its integration status, available operations,
limits and features still missing. See
[support levels and evidence](support-levels.md) for connector status,
maintenance ownership and planned connectors.
Inspect the installed CLI build with `braidplane data-source capabilities`.

| Connector | Typical use | Native-file streaming | SQL-result streaming |
|---|---|---|---|
| [PostgreSQL](postgresql.md) | SQL reads, inserts, updates, and upserts | — | `format: file` SELECT export |
| [MySQL](mysql.md) | SQL reads and database-native writes | — | `format: file` read query export |
| [Google Workspace](google-workspace.md) | Selected-file Sheets, Drive, Docs and Slides operations | Drive file read/create/update; Docs/Slides PDF export | — |
| [BigQuery](bigquery.md) | Warehouse query jobs and row appends | — | `format: file` single SELECT job |
| [Snowflake](snowflake.md) | Parameterized warehouse reads, INSERT and keyed MERGE sinks | — | `format: file` query export |
| [MongoDB](mongodb.md) | Document queries and writes | — | — |
| [HTTP](http.md) | Explicit API requests and response payloads | File responses and retained request bodies | — |
| [Stripe](stripe.md) | Revenue reads for customer and payment reconciliation | — | — |
| [HubSpot](hubspot.md) | CRM search/list and unique-key upserts. Beta company changes, links, archives and archive reads | — | — |
| [FTP](ftp.md) | Explicit FTPS file reads and writes | `format: file` read/write | — |
| [Git](git.md) | Manually authenticated repository files | `format: file` read/write; Linux workers | — |
| [GitHub](github.md) | Repository files through a GitHub App installation | `format: file` read/write; Linux workers | — |
| [GitLab](gitlab.md) | Repository files and [project reports](gitlab.md#read-project-reports) through managed OAuth | `format: file` read/write; Linux workers | — |
| [S3](s3.md) | Structured objects and raw file transfers | `format: file` read/write | — |

**Native-file streaming** preserves bytes. **SQL-result streaming** serializes
query records incrementally into one JSON file (`column_names`, `rows`,
`row_count`) for delivery to a native-file destination. Both stage encrypted
chunks before destination writing. A `file` payload capability alone does not
mean every operation streams. A dash means that streaming mode is unavailable.
See [streaming modes and limits](streaming.md) for settings and restrictions.

Each guide includes connection settings, authentication and permissions,
connection testing, metadata discovery, read/write examples, operation fields,
pipeline behavior, and troubleshooting. The examples use synthetic data and
state which provider resources must already exist.

## Understand the capabilities

**Connection testing** checks access to the configured system. **Schema refresh**
retrieves metadata, such as columns, CRM properties, file fields, or API
operations. The type and completeness of that metadata depend on the connector.
Queries and writes use the permissions required by their specific operation.

An **operation** is the specific query, request, or file action a step performs.
Its payload must match the next step. SQL transforms require row-normalized
inputs; arbitrary JSON transformations and implicit file conversions are not
available.

Some sources support **incremental checkpoints**: SQL databases, BigQuery,
Snowflake and MongoDB use watermarks. MongoDB can also [read collection changes](mongodb.md#read-changes-from-one-collection). HTTP supports timestamp watermarks and
cursors. HubSpot supports cursors and a [company modification watermark](hubspot.md#resume-after-a-successful-run). The operation
must apply the corresponding filter or cursor. S3 can [track versions under one prefix](s3.md#read-changes-under-a-versioned-prefix).
Google Workspace can [skip unchanged files](google-workspace.md#skip-unchanged-files).
Git, GitHub and GitLab can [skip unchanged branches](git.md#skip-a-read-when-the-branch-is-unchanged). FTP reads the whole file. Checkpoints are not change-data-capture
or automatic synchronization.

Start with [Connect a system](connect-a-system.md) when you are ready to configure
a connection in your workspace.
