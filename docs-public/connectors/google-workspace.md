# Google Workspace

Before running a saved read or deploying a report, [review Google data sharing](google-workflow-use.md).

## Integration status

**Preview.** [Support levels and provider evidence](support-levels.md#evidence-record)

- **Available.** Read or update Sheets ranges, read or write Drive files, and create blank Docs or Slides, replace text and export PDF.
- **Limits.** Picker grants apply to selected files. Selecting a folder does not grant access to its existing children. Native Docs and Slides have historical evidence for the recorded scope. Tagged provider verification is tracked in [#247](https://github.com/Braidplane/braidplane-core/issues/247).
- **Not integrated.** Change data capture, native layout editing and sharing administration.

Read and update selected Sheets ranges and Drive files, or use bounded native
Docs/Slides operations. Authorize files through Google Picker, then use the
operations below. See [support levels and evidence](support-levels.md) for
connector status and provider requirements.

See [streaming modes and limits](streaming.md) for this connector’s native-file
streaming operations and operator settings.

## Connect and authorize

The deployment operator configures a Google OAuth web client and Picker settings
and enables the Drive, Sheets, Docs and Slides APIs. Connect Google Workspace in
data sources or run:

```sh
braidplane data-source provider onboard google_workspace --name workspace
```

Open `install.authorization_url` privately in a browser signed in as the member
who ran the command. Review the source and permissions, then decline or continue
to Google. The link expires in ten minutes. If it expires, reconnect from the
saved source. Reconnecting and choosing files each require a new review.

Static credentials, static data-source creation and unsaved draft connection
tests are unavailable. The managed grant uses `drive.file`, `openid` and `email`.
Braidplane connections default to read-only; provider permission alone cannot
enable writes. Reconnect through explicit consent after revocation or scope
changes. Testing-mode grants expire after seven days.

Choose **Select files with Google** in the operation editor using the connected
account. Authorize each existing file individually, even inside a selected
folder. Braidplane can also access files it creates there.

### Refresh the file list

In **Schema**, refresh the inventory to see files authorized for the app.
Braidplane saves names, file IDs and MIME types without opening file contents.
A native refresh lists up to 100 files. Delegated refreshes can read more
pages within the configured limits. Use the `list` operation with continuation
tokens to browse additional pages.

The inventory has no automatic expiry. Refresh it after sharing changes in
Drive. A successful reconnect clears the list, even for the same account.
Refresh it again to see the current files. A cancelled or failed reconnect
keeps the previous connection and list.

Revoking access in Braidplane, detecting a revoked Google grant during token
renewal, deleting the source or restoring it also clears the list. Review saved
queries, execution history, replay data and destination copies separately.
Clearing a file list does not erase those records or undo writes.

## Operations and payloads

| Resource | Operations | Scope |
|---|---|---|
| `spreadsheet` | `read`, `update` | Explicit spreadsheet ID, worksheet ID and bounded A1 range. Read normalizes header-based values to rows. Update writes one exact RAW rectangle with ordered columns and matching rows. |
| `file` | `list`, `read`, `create`, `update` | Drive JSON/CSV/file bytes. Create requires an authorized folder; update requires the exact file ID and changes content only. |
| `document`, `presentation` | `read`, `create`, `update`, `export` | Structured native content, blank native creation, case-sensitive text replacement, or PDF file export. |

Structured Drive reads require a `.json` or `.csv` extension matching the
selected format. Use `format: file` to read arbitrary file bytes.

Example source statement, using an already-authorized synthetic spreadsheet:

```json
{"type":"google_workspace","resource":"spreadsheet","operation":"read","spreadsheet_id":"book","worksheet_id":0,"range":"A1:C10"}
```

Reads require unique nonblank string column headers in the first selected row.
An update writes the exact rectangle. Pass `columns` and `rows`. Use
`rows: "{{input}}"` to write rows from the pipeline.

Pass IDs as strings, for example `{"id":"9007199254740993"}` or `{"id":"00123"}`.
[Sheets accepts numbers as doubles](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values#ValueRange),
so long numeric IDs can lose digits. RAW writes keep strings as text, even
when they start with `=`. A mapped `null` clears the cell. If a row omits
a mapped key, Core rejects the entire update before contacting Sheets.

Renaming a tab keeps saved reads and updates on that tab. Writes follow cell
coordinates when someone sorts or moves rows. Reserve the destination range
for the pipeline and check its contents before retrying an unconfirmed update.

Native text updates require `file_id`, `match_text` and string `content`.
They replace every exact case-sensitive match; zero matches is a valid result.
Native create needs `folder_id` and `name` and creates a blank file, not a
template copy or rendered pipeline input.

## Skip unchanged files

If you run the same query on a schedule, `file_version` can save a download.
It works with an inline Sheets range, a CSV or JSON file in Drive, or a
structured Docs or Slides read. You need download permission on the selected file.
Saved queries, file listings, raw downloads and PDF exports always use full reads.

For example, replace `orders` with the ID of a CSV file you picked. Add the
query to your pipeline and connect the sink before the first run. A successful
query-only run can already save the checkpoint.

```yaml
- kind: query
  slug: changed-orders
  query:
    data_source_ref: selected-orders
    operation_type: google_workspace
    operation_inline:
      type: google_workspace
      resource: file
      operation: read
      file_id: orders
      format: csv
    incremental:
      checkpoint_kind: cursor
      cursor: file_version
```

The first run reads every row. On later runs, Braidplane checks the Drive
version. If it matches, the query returns zero rows. Set
`empty_input_policy: skip` on sinks that should do nothing in that case.
An empty result alone cannot tell you whether the file was cleared.

Any new version triggers a full read of the selection, even if someone edited
a different tab. Use a sink that can safely receive the same rows again.
The query supplies no deletion records. Use full reads if you need to pick up
recalculated values that may change without a new file version.

If Drive returns a partial file or the version changes during a read,
Braidplane discards the rows and keeps the previous checkpoint. Retry from
that checkpoint. Each file, range and format has its own checkpoint history.
The first run for a new selection reads it in full.

## Delivery and limits

Each write has one provider attempt. Native Docs/Slides writes and file creation
require `unsafe` replay. Only identical fixed-coordinate Sheets updates may use
`naturally_idempotent`. Inspect remote state after an ambiguous failure before
replaying; creation can duplicate files and text replacement can change further
matches. Provider edit/download permissions still apply.

Shared execution time, row and byte limits apply. Drive PDF exports also have a
10 MB provider limit. Layout/formatting edits, template copying, conversion,
arbitrary provider batches, sharing administration and scripting are unsupported.
Proof checks target metadata only; it neither reads file content nor executes
a write. The customer owns target selection and business mappings; Braidplane
owns the implemented native adapter and managed token-refresh behavior.
