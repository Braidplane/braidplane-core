# Git

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Read repository data files and commit file writes over manually configured HTTPS or SSH connections.
- **Limits.** Reads cover the selected file in full. The write credential needs push access to the target branch.
- **Not integrated.** Native issue and pull-request extraction.

Read or write data files in a repository using an HTTPS or SSH connection.
Use Generic Git for public HTTPS repositories and manually authenticated
repositories, including enterprise or self-managed providers.

Use the [shared connection workflow](connect-a-system.md) to create this data
source in your workspace. You can read this guide without an account or
provider resources. Running examples requires provider resources appropriate for your evaluation.

See [streaming modes and limits](streaming.md) for this connector’s native-file
streaming operations and operator settings.

## Connection settings

| Field | Required | Type | Default | Notes |
|---|:---:|---|---|---|
| `repo_url` | yes | string | — | Git repository URL over HTTPS or SSH; plain HTTP is unsupported |
| `default_branch` | no | string | — | Branch used when operation-level branch is omitted |
| `base_path` | no | string | — | Base directory for listing files and resolving relative query paths |
| `allow_private_hosts` | no | boolean | `false` | Requires private host access to be enabled for the deployment; hosted/default deployments reject `true` |

## Authentication and permissions

| Field | Required | Notes |
|---|:---:|---|
| `auth_type` | yes | `https` or `ssh` |
| `username` | required for authenticated HTTPS | HTTPS username |
| `token` | required for authenticated HTTPS | HTTPS token or password |
| `ssh_private_key` | required for `ssh` | PEM/OpenSSH private key |
| `ssh_passphrase` | no | Passphrase for encrypted SSH private key |
| `ssh_known_hosts` | required for `ssh` | OpenSSH `known_hosts` entries used to verify the Git server host key |

For a public HTTPS repository, omit both `username` and `token`. Core saves
the source as read-only. To test or create it with the CLI, set
`credentials.auth_type` to `https` in the request file or pass
`--git-auth-type https` with the repository URL.

Use read-scoped credentials and `read_only: true` for an authenticated source.
A destination needs permission to push to the chosen branch. Verify SSH host
keys through a trusted channel; do not disable host-key verification. Plain HTTP
URLs are unsupported. Hosted/default execution blocks private and loopback endpoints.
For managed provider setup see [GitHub](github.md) or [GitLab](gitlab.md).

Delegated SSH schema refresh and saved reads require an explicit SSH user and
a saved default branch. For a nondefault SSH port, store the host key under
`[hostname]:port` in `ssh_known_hosts`.

## Test and discover

Test repository access and discover its branches. Refresh clones the repository
and recursively discovers regular files under the base path. It skips symlinks
and `.git`. Normal schema views use the cached result. Discovery keeps safe
metadata and warnings for unreadable or unsupported samples; a listing quota
failure leaves the previous cache unchanged. An explicit file operation can
still be valid when discovery reports a warning.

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

This direct write example stores one synthetic record as JSON and pushes to
`main`. Choose a writable test branch before running it. A pipeline sink gets
its content from the upstream step. For both ways to configure the destination,
see [Generic Git and FTP file sinks](../getting-started/pipeline-specifications.md#generic-git-and-ftp-file-sinks).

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

Structured reads require a matching filename extension. Use `.csv`, `.json`,
or a supported Excel extension. Use `format: file` to read bytes from a file
with a different extension or no extension.

| Field | Meaning |
|---|---|
| `type` | Connector operation discriminator shown in the examples |
| `operation` | `read` or `write` |
| `path` | Relative file path or object key |
| `format` | `auto`, `csv`, `json`, `spreadsheet`, or `file` |
| `delimiter`, `has_header` | CSV parsing controls |
| `sheet`, `range`, `has_header` | Worksheet and A1 range controls |
| `content` | Direct write payload; pipeline input takes precedence |
| `overwrite` | Set `false` to create a new file only. The default is `true`. |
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

Delegated pipeline writes use the saved default branch and credential of an
HTTPS or SSH connection. For SSH, save the login and trusted host key.

With `overwrite: false`, Core refuses the write if the path already exists.
If the branch advances before Core pushes, the push can fail. Check the branch
and choose a new path if another writer created the file.

Structured reads load the whole file within the configured limits.
`format: file` uses retained streaming. For a fixed CSV or JSON path, you can [skip unchanged branches](#skip-a-read-when-the-branch-is-unchanged). Run history shows row counts and fields for structured
reads, write counts where available, and file metadata. You cannot download
the original bytes from run history.

### Skip a read when the branch is unchanged

Use the Beta `branch_tip` cursor for one CSV or JSON file in a read-only
Git, GitHub or GitLab source. Choose a default branch on the connection.
The example uses a source build that includes this cursor.

```yaml
- kind: query
  slug: changed-orders
  query:
    data_source_ref: selected-orders
    operation_type: git
    operation_inline:
      type: git
      operation: read
      path: orders.csv
      format: csv
    incremental:
      checkpoint_kind: cursor
      cursor: branch_tip
```

Add your sink before the first run. A successful source-only run can
advance the checkpoint. The first run reads the file in full. Later runs
check the branch before downloading content. An unchanged branch returns
zero rows. Any new commit can repeat the entire file, even if it changed
another path. For example, a change to `.gitattributes` can alter the line
endings Core reads without changing the file's stored bytes.

If a sink overwrites a file or object, set `empty_input_policy: skip` on
the sink step. Otherwise an unchanged branch can replace the destination
with an empty result. This setting also skips a file that has no data rows.

Use a key that makes repeated rows safe to write. Each read sees one
snapshot. It can miss intermediate edits between runs. A missing file or
branch stops the read. Core never treats missing access or a missing path
as a deletion. If the branch moves during checkout, retry from the last
committed checkpoint. If it moves after Core records a window, start a
new run after checking the destination for any partial writes.

### Check a failed push

Open the destination branch and check the commit history for the file.
Use the commit at the time of the run. A later edit can hide a successful
write.

- **Core lost the reply.** Compare the committed file with the input. If the
  intended change already landed, avoid pushing it again. If you cannot tell which
  commit belongs to the run, ask the repository owner before starting a new run.
- **A pre-receive hook declined the push.** Review the branch rules and hook
  output with the repository owner. A hook can trigger work outside Git even
  when the branch stays unchanged. Check those effects before retrying.

In the [SSH recovery tests](support-levels.md#git-push-recovery), Core
blocked replay in both cases.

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

Managed GitHub and GitLab repositories can also receive optional
[Proof assessments](../getting-started/proof.md) of pipeline changes. Generic
Git has no managed provider Proof intake; repository file operations remain
independent of assessments.

Reading CSV/JSON files as data and using Git to distribute pipeline definitions
are separate uses of the connection. Project settings can import an existing
pipeline repository with an explicit branch and directory. This connector’s
project import flow does not create a new repository.

## Limits and troubleshooting

- No result pagination or watermark filtering.
- Repository operations use shallow clones, which adds overhead to frequent reads.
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
