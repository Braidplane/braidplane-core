# GitLab

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Read repository files and commit file writes through an organization OAuth connection to a verified project.
- **Limits.** Repair an expired or revoked grant before retrying the operation. [#106](https://github.com/Braidplane/braidplane-core/issues/106) tracks improvements to credential recovery.
- **Beta.** [Read issue or merge request states](#read-project-reports) for the selected project.

For pipeline changes in a managed GitLab repository, optional
[Proof assessments](../getting-started/proof.md) publish informational MR notes
with exact-head results and protected receipt links. These are separate from
repository access and are not GitLab CI statuses or merge gates.

Read and write repository data through a managed GitLab connection. Select
one project after authentication; use its stable project identity for the
connection and the shared Git operation format for files.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

See [streaming modes and limits](streaming.md) for this connector’s native-file
streaming operations and operator settings.

## Connect and authenticate

1. Connect GitLab in organization settings and grant access to the project.
2. Create a GitLab data source and select the repository.
3. Choose **Read-only source** or **Write-enabled repository**. Set a base
   path if you only need files in one directory.
4. Save the source, then refresh its schema to list the files.

Read-only OAuth grants request `read_user`, `read_api`, and `read_repository`.
Writable grants request `read_user`, `api`, and `write_repository`. Choosing a
project binds the Braidplane data source, but does not restrict the user-scoped
OAuth token to that project. Provider access and protected-branch rules still
apply. Reauthorization may be needed when changing requested access.

If you have a project access token, use [Generic Git](git.md) for
repository files. Choose HTTPS and enter the repository URL, username
and token there. The managed GitLab connector accepts the organization's
OAuth connection only.

| Setting | Meaning |
|---|---|
| Authentication | Organization GitLab OAuth connection |
| Project | One verified stable project ID |
| Default branch | Inherited from the selected project |
| `base_path` | Optional scope for discovery and relative file paths |

Use [Generic Git](git.md) for SSH keys and self-managed repository URLs.
Core encrypts saved credentials and omits them from API responses.

## Test and discover

Test repository access and discover its branches. Refresh clones the repository
and recursively discovers regular files under the base path. It skips symlinks
and `.git`. Normal schema views use the cached result. Discovery keeps safe
metadata and warnings for unreadable or unsupported samples; a listing quota
failure leaves the previous cache unchanged. An explicit file operation can
still be valid when discovery reports a warning.

## Read project reports

Use the Beta `project_report` operation to list non-confidential issues or
merge requests updated during a fixed period. Use a read-only GitLab OAuth
source with `read_api` and no base path. A path can limit file access, but
issues and merge requests belong to the whole project.

Run the pipeline under a standing grant, for example on a schedule, or
through a delegated pipeline request. A direct query or an ordinary
manual run cannot read a report.

On a source build with this operation, add an inline query like this one.
Bind `selected-project` to your read-only GitLab source in each environment.
The connection supplies the project ID. To report on merge requests, set
`object_type` to `merge_requests`.

```yaml
- kind: query
  slug: issues
  query:
    data_source_ref: selected-project
    operation_type: git
    operation_inline:
      type: git
      operation: project_report
      object_type: issues
      updated_from: "2026-01-01T00:00:00Z"
      updated_before: "2026-01-02T00:00:00Z"
```

Both timestamps are inclusive. Use UTC whole seconds ending in `Z`. A record updated at
midnight can appear in two adjacent reports. The result contains
`project_id` and `iid` as text, the current `state` and `updated_at` in UTC.
Keep issue and merge request reports separate because they can share a
number. A merge request from a fork belongs to its target project.

Core reads up to ten pages and 1,000 rows. A failed page discards the
whole report. If GitLab sends a record count, Core checks it against the
rows it receives. Retry the same period if the count changes or the rows
do not match. Narrow the period if you hit a limit. After a rate limit,
wait before rerunning the report.

Edits can move records between pages even when the count stays the same.
Use this for reporting only. It has no checkpoint and cannot reconstruct
every state change.

## Read example

Place a synthetic `customers.csv` file in the configured base path or prefix:

```csv
id,email
1,alex@example.com
```

This read returns one row with `id` and `email`. Adapt the path and, for Git,
the branch to your connection.

```json
{
  "type": "git",
  "operation": "read",
  "path": "customers.csv",
  "format": "csv",
  "has_header": true,
  "branch": "main"
}
```

## Write example

This direct write example stores one synthetic record as JSON. It commits
and pushes to `main`; choose a writable test branch before running it. For a pipeline
sink, upstream input replaces the inline content; do not rely on inline sample
content being written when the pipeline supplies rows.

```json
{
  "type": "git",
  "operation": "write",
  "path": "exports/customers.json",
  "format": "json",
  "content": [
    {
      "id": 1,
      "email": "alex@example.com"
    }
  ],
  "branch": "main",
  "message": "Export synthetic customers"
}
```

## Operation reference

| Field | Meaning |
|---|---|
| `type` | Connector operation discriminator shown in the examples |
| `operation` | `read`, `write` or the pipeline-only `project_report` |
| `object_type` | For reports, `issues` or `merge_requests` |
| `updated_from`, `updated_before` | Inclusive report bounds in UTC whole seconds ending in `Z` |
| `path` | Relative file path or object key |
| `format` | `auto`, `csv`, `json`, `spreadsheet`, or `file` |
| `delimiter`, `has_header` | CSV parsing controls |
| `sheet`, `range`, `has_header` | Worksheet and A1 range controls |
| `content` | Direct write payload; pipeline input takes precedence |
| `branch` | Optional branch/ref override; writes need a writable branch |
| `message` | Commit message for a write |

Use `{{parameter_name}}` in supported paths and worksheet/range fields. Runtime
values such as `{{runtime.run.date}}` use UTC and are supplied by Braidplane;
do not declare your own query parameters under the reserved `runtime.` prefix.

## Pipeline and format behavior

Use `operation_type: git`. Structured reads normalize CSV, JSON, and Excel
workbooks to rows. `format: file` preserves opaque bytes for pass-through sinks.
Sink operations receive upstream `input`; it takes precedence over saved inline
content. CSV input stays raw for CSV output. JSON and spreadsheet output require
structured input, so CSV-to-JSON or CSV-to-spreadsheet needs an explicit transform.

Use the Beta [branch tip cursor](git.md#skip-a-read-when-the-branch-is-unchanged)
to skip unchanged branches for a fixed CSV or JSON path. Other structured
file reads load the full file. `format: file` uses retained streaming. Results expose row counts and fields for structured reads, write
counts where available, and safe file metadata. Raw bytes are not retained in
historical run diagnostics for later download.

### Spreadsheet example

Given an Excel workbook with a sheet named `Customers` and header cells
`id,email`, this operation reads the selected table as rows:

```json
{
  "type": "git",
  "operation": "read",
  "path": "customers.xlsx",
  "format": "spreadsheet",
  "sheet": "Customers",
  "range": "A1:B20",
  "has_header": true,
  "branch": "main"
}
```

Supported workbook extensions are `.xlam`, `.xlsm`, `.xlsx`, `.xltm`, and `.xltx`.
When `sheet` is omitted, the first worksheet is used; worksheets are not merged.
`range` belongs to that sheet and does not include its name. Explicit
`has_header: true` makes the first selected row the column names. Without an
explicit choice, an all-numeric first row is treated as headless with `col_N`
column names. Empty selected cells become empty strings.

For writes, `range` is the top-left starting cell. Braidplane creates a new
workbook; it does not preserve existing formatting, charts, macros, or template
metadata and does not evaluate formulas. OpenDocument workbooks are unsupported. Advanced workbook handling is tracked in [#39](https://github.com/Braidplane/braidplane-core/issues/39).

## Repository data and pipeline definitions

Reading CSV/JSON files as data and using Git to distribute pipeline definitions
are separate uses of the connection. Project settings can import an existing
pipeline repository with an explicit branch and directory. This connector’s
project import flow does not create a new repository.

## Limits and troubleshooting

- File reads have no result pagination. Project reports handle pages internally.
- File operations use shallow clones, which add overhead to frequent reads.
- Paths must be repository-relative; absolute paths and traversal are rejected.
- Missing repository/branch: check the selected identity, provider access, and
  branch discovery. Empty schema: inspect the base path and supported file types.
- Push rejection: check read-only mode, contents-write permission, and branch
  protection. File writes push directly; they do not automatically open a PR.
- Refresh metadata after repository files change. A successful clone does not
  guarantee that a push is allowed.

See [operation and pipeline basics](connect-a-system.md#use-the-examples) for
where to use these statements, parameters, environment bindings, and replay
safety. Return to the [connector directory](index.md).
