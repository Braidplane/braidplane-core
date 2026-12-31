# Connector package inventory

The [registry](../connector/registry.go) constructs
the 13 connector kinds below. The [catalog](../pkg/connector/catalog/catalog.go)
defines operation identifiers, payload and binding modes, replay strategies,
schema families and supported Proof observations. The
[package boundary](PACKAGE_BOUNDARIES.md#connector-boundary) assigns ownership.

| Registered kind | Provider client and connection configuration | Resolved credential inputs | Pipeline source and sink payloads | Schema discovery and selected-resource Proof | Provider-specific limits and typed error examples |
|---|---|---|---|---|---|
| PostgreSQL | `pgx/v5`, host/port/database, SSL mode and connect timeout. Trusted runtime can supply a private dialer and pool settings. | Username and password | Authored SQL reads rows or exports a file. SQL sink binds native rows, normalizes JSON/CSV or uses explicit file binding. | SQL catalog. `postgres.table_metadata` | Pool and statement deadlines, read-only execution, row and file budgets. The internal Applications reader checks a restricted role and fixed projection using `SELECT … FROM ONLY` in a read-only transaction. Guarded queries recheck authority between preparation and execution. Guarded sinks report a lost write acknowledgement as uncertain. [Opt-in result capture](PIPELINE_RESULT_CAPTURE.md) verifies keyed writes against transaction receipts. [Ordinary write receipts](ADR_POSTGRES_SINK_RECOVERY.md) remain disabled. See `SourceSchemaReferenceInvalid` and `DestinationConstraintViolation`. |
| MySQL | `go-sql-driver/mysql`, host/port/database and connect timeout | Username and password field, which can be empty | Authored SQL reads rows or exports a file. SQL sink binds native rows, normalizes JSON/CSV or uses explicit file binding. | SQL catalog. `mysql.table_metadata` | Connection and execution deadlines, read-only execution, row and file budgets. Guarded statements recheck authority before execution. Guarded sink writes report a lost acknowledgement as uncertain. See `InvalidCredentials` and `ConnectionFailed`. |
| BigQuery | Local client wraps `google.golang.org/api/bigquery/v2`. Project, location, default dataset, endpoint, timeout and maximum billed bytes. | Service-account JSON or a resolved access token and its granted scopes. Read-only OAuth uses `bigquery.readonly`. Writes require `bigquery`. | Query reads rows or exports a file. Delegated pipeline reads use one native table in the saved project. `insert_rows` appends rows, including normalized JSON/CSV. | Dataset/table/field catalog. `bigquery.table_metadata` supports an append-capability claim. | Billed-byte ceiling, job timeout and response and stream budgets. Read-only exports skip job cancellation. Delegated reads verify the query job and complete pages. Delegated append sinks suppress automatic retry for partial or unconfirmed writes. |
| Snowflake | Local client uses `gosnowflake/v2`. Account, warehouse, database, schema, role, timeout and WIF object grants. | Username/password or trusted WIF token source | SQL reads rows or exports a file. Delegated reads use a single ordinary table and complete inline results. Delegated pipeline sources can retain those results as a file. Authored `INSERT SELECT FROM input` consumes rows or normalized JSON/CSV. A keyed MERGE accepts full text rows. | SQL catalog. Delegated refresh supports complete inline results from the saved public account. No selected-resource Proof observer. | WIF object and statement restrictions, deadline, row and file budgets. Pipeline appends require a single nonnegative inserted-row count. Merge receipts must cover every row. See `InvalidCredentials` and `ExecutionUnavailable`. |
| HTTP | `net/http` and `kin-openapi`, base URL, health path, OpenAPI URL and request/schema timeouts | Optional API key and header, bearer token (with destination when OAuth-resolved), basic auth or secret headers | Reads JSON, CSV, file or multipart form. Supports bounded GET traversal and read-only POST searches with a top-level JSON cursor. Both reject pending (202) and partial (206) pages. Acknowledgement can require specific 2xx codes and JSON checks. Sink binds rows/JSON, raw CSV/file or form fields to authored requests. Bounded per-record PUT and PATCH operations send mapped fields to record-specific URLs and reconcile uncertain effects with GET. | Optional OpenAPI operations. No selected-resource Proof observer. | Egress and redirect policy, request/response bytes, pagination, deadlines and conditional retries. See `ExecutionRedirectLimitExceeded` and `HTTPAcknowledgementUncertain`. |
| MongoDB | `mongo-driver/v2`, host/port/database, auth database and connect timeout | Username and password | Find, aggregate and counts return JSON. Beta collection_changes reads a replica-set snapshot, then bounded change events. It needs find and changeStream on the collection and listCollections on the database. Writes use explicit document/filter/update bindings. Ordinary upserts map one string field to `_id` and set the other scalar fields. | Collections and field schema. `mongodb.collection_metadata` | Delegated schema, reads and mutation sinks use a direct guarded connection and pin collection UUIDs. Saved and queued reads support bounded single-collection operations and bind cursor fetch and cleanup to the returned ID. Delegated mutation sinks suppress automatic retry for partial or unconfirmed writes. |
| Stripe | Official stripe-go SDK, fixed Stripe API endpoint | Resolved OAuth access token or restricted account key matched to test/live mode | Lists customers, subscriptions, invoices and PaymentIntents. Invoice backfills require currency and all three amounts. Inline invoice changes accept a null status and return current rows or keyed draft deletions. A seeded event watermark can resume with overlap. Source-only. | Delegated refresh projects the fixed catalog locally using saved credential metadata. | One page by default, bounded invoice creation and event windows, no automatic retries. |
| HubSpot | `pkg/hubspot/crm` HTTP client, optional base URL and timeout. Operations select the CRM object and properties. | Private-app token or resolved access token and scopes | List and search return rows. `list_archived` pages through currently archived companies. Keyed upsert consumes mapped rows or normalized JSON/CSV. Inline company links and archives take one row of record IDs and require unsafe replay. See [partial updates and clears](../docs-public/connectors/hubspot.md#partial-updates-and-clears). | CRM object/property catalog. `hubspot.contact_metadata` supports a source live-identity claim. | Request deadline, bounded pages and response size, distinct record IDs across keyed batches, and aggregate batch progress on failed upserts. See `InvalidInput` and `ExecutionRowLimitExceeded`. |
| FTP | `jlaffaye/ftp`, host/port, base path and connect timeout | Username and password | File reads produce rows or raw file bytes. Writes serialize rows/JSON/CSV to compatible formats or stream native files. | File discovery. The private artifact broker verifies CSV size and digest before parsing. No selected-resource Proof observer. | Path scope, operation deadline, file/sample budgets and bounded spreadsheet parsing. Ordinary buffered overwrites stage the file in the destination directory. The account needs permission to create and delete the temporary file and rename it over the destination. Delegated buffered writes and buffered writes with `overwrite: false` upload directly to the target. Guarded transfers suppress automatic retry for an unconfirmed upload, rename or temporary-file deletion. |
| Git | `pkg/repostore` with Git/OpenSSH, repository URL, branch and base path | HTTPS credentials or SSH key, optional passphrase and host keys | Reads repository files as rows or raw bytes. Writes serialize compatible payloads or commit native files. Delegated HTTPS and SSH sinks can update the saved default branch. | File discovery. No selected-resource Proof observer. | Delegated schema refresh and saved reads use guarded HTTPS or SSH fetches. SSH requires an explicit user and saved host keys. The guarded push binds the previous and new commits and suppresses retries after a lost acknowledgement. See `InvalidCredentials` and `ValidationFailed`. Beta branch_tip skips unchanged branches for one CSV or JSON path. |
| GitHub | Same Git adapter. Core resolves installation repository identity to the runtime URL, branch and path. | Resolved GitHub App installation token for managed access | Same repository file reads/writes as Git. | File discovery. No selected-resource Proof observer. | Git limits and repository/branch permissions. Uses the Git error mapping. |
| GitLab | Same Git adapter. Core resolves the selected project to the runtime URL, branch and path. | Resolved GitLab OAuth token for managed access | File reads and writes. The adapter can also read up to 1,000 issue or merge request states from one verified, read-only project. It excludes confidential issues and checks the record count when GitLab provides one. Only inline reads under a standing grant or delegated pipeline request without a base path can request a [project report](../docs-public/connectors/gitlab.md#read-project-reports). | File discovery. No selected-resource Proof observer. | Git limits and project/branch permissions. Uses the Git error mapping. |
| S3 | Local client wraps AWS SDK for Go v2. Endpoint, bucket, region, prefix, path style and timeout. | Access key, secret and optional session token | Object reads return rows or native file bytes. Inline version_changes returns changed object rows and a private inventory cursor. Buffered create-if-absent uses AWS S3 conditional PutObject. Object puts serialize compatible payloads or stream native files. | Object listing/file discovery. `s3.object_metadata` | Saved bucket and prefix, bounded objects and listing, and delegated multipart authority checks. Compiled deployment review and execution check the same pinned S3 boundary. An unconfirmed completion requires read-only reconciliation. If Core cannot confirm an abort, check for incomplete uploads. |
| Google Workspace | `pkg/googleworkspace` wraps official Drive, Sheets, Docs and Slides clients. Connection config selects the selected-files access mode. | Resolved OAuth access token and granted scopes | Sheets rows, Drive files and Docs/Slides reads/exports. Inline row reads skip unchanged Drive versions when configured. Partial downloads return no file or new cursor. Sinks update Sheets ranges, create/update Drive files or create/update native text content. | File discovery. `google_workspace.worksheet_metadata` and `google_workspace.file_metadata` | Selected-file scope, bounded lists, cells, file bytes and deadlines. Delegated worksheet operations use numeric IDs. Delegated writes suppress retry after an uncertain acknowledgement. |

All adapters implement [Connector](../connector/types.go).
Operation JSON and typed parameters enter the adapter, and
[`ExecutionResult`](../pkg/connector/result/result.go) carries normalized data and safe
metadata. Adapters use [`xerror`](../pkg/xerror/xerror.go) for typed failures such as invalid
operations, connection failures and limit violations. Callers check both the
returned error and `ExecutionResult.Error()` according to the existing contract.

S3, FTP and Git share a file writer. It preserves numeric literals in JSON
and CSV and rejects numbers too large for a numeric workbook cell before
upload. Use strings for IDs that a spreadsheet application might round.

The private [PostgreSQL change reader](../connector/postgres_capture.go)
uses the connector factory to resolve credentials for each call. It opens
dedicated sessions outside the SQL pool. The setup preview checks the
table, publication and proposed slot name without creating a slot or
copying rows. Setup checks the source again. A private endpoint grant for SQL
does not authorize replication. Pipeline authors cannot select this reader.

HubSpot's [inline company search](../docs-public/connectors/hubspot.md#read-company-changes)
uses one row and byte budget across pages. Its watermark records the run cutoff after sink success. A failed page discards the whole
window. List, search and archive reads return one page per request.
They reject incomplete pages, duplicate record IDs within a page and
next cursors that are empty or repeat the request cursor.

Core supplies [execution limits](../connector/types/param.go)
and trusted transport policy. Adapters apply the relevant fields and honor context
cancellation. Shared [schema quotas](../pkg/connector/schemaquota/quota.go) bound discovery,
[file streams](../pkg/connector/filestream/retained.go) carry bounded transfers, and
[sink bindings](../pkg/sinkbinding/doc.go) and [write guards](../pkg/connector/writegate/gate.go)
carry sink metadata and the runtime guard to the write boundary. Core owns
admission and retry orchestration. HTTP's adapter-level write retries require its existing sink
marker and idempotency conditions.

The [provider-call guard](../pkg/connector/providercall/guard.go) carries a
Core authority check to HTTP schema and saved-read requests, PostgreSQL schema
discovery and statement dispatch, MySQL connection, catalog and statement
dispatch, HubSpot OAuth renewal, CRM reads and queued upsert batches,
Stripe OAuth renewal and saved list requests, S3 listing, object reads and
queued writes, and FTP control writes, passive connections and upload data. See
[delegated provider calls](DELEGATED_PROVIDER_CALLS.md)
for the supported operations and acceptance cases.

Proof observers implement [`MetadataObserver`](../pkg/proofevidence/metadata.go) through
the [connector observation contract](../connector/observation.go).
Adapters own selector matching, provider metadata reads and typed assessments
using `ProofVerdict` and `ProofDiagnostic`. Core owns grant admission, protected
transport, the durable ledger and receipts. Schema discovery and Proof use
distinct contracts.
