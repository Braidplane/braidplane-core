# Operator sink recovery

Run details show a delivery outcome for each attempted sink, regardless of
run success: `confirmed` (ledger completion), `failed` (pre-dispatch failure),
`unknown` (an attempt may have reached the provider), or `no_op` (empty input
skipped without dispatch). Old runs without this evidence show outcome
unavailable. A connector error or lost acknowledgement does not prove absence
of external writes. Unvisited sinks have no delivery evidence for that run.

In API run details and the MCP tool `get_pipeline_run`, look for
`sink_recovery_hint` next to `sink_delivery_outcome` in the step input.
The CLI and run page use the same guidance. If your view hides the operation,
the hint can explain a ledger claim without identifying the destination.
The server still checks permissions and retained inputs when you request
recovery.

`POST /organizations/{slug}/projects/{project_slug}/environments/{environment_slug}/runs/{run_slug}:recover`
and **Attempts & recovery → Recover sink delivery** recover terminal sink
failures with retained outputs for every source and transform. Terminal attempts
with the explicit `worker_ownership_lost` cause are also eligible when a retained
queue row proves ownership has ended and every sink declares a repeat-safe
strategy. Running ownership, absent queue records and unrelated platform failures
remain refused. Native queue rescue and terminal reconciliation must finish
before recovery; worker silence alone does not establish a fence. Execute permission
and protected-environment confirmation are required. The original immutable
version, resolved datasource references, retained inputs, incremental source
windows and effect identity are reused. Source query parameters supplied through
`runtime.input` are not resolved again because their retained outputs replace
source execution. Those request-local values remain unpersisted. Recovery reuses the saved rows. It usually leaves the source
checkpoint alone. A window feeding HTTP `record_updates` can advance after
all required writes are confirmed if the original checkpoint still matches.
If another run moved the checkpoint, Core can refuse recovery before dispatch
or block the checkpoint commit even when delivery succeeds. Check both
statuses. A backfill leaves the regular checkpoint alone. Recovering a
recovery keeps the original effect identity. Intent and terminal outcome are durable security audit
events linked to the original run and version; unavailable intent auditing
prevents dispatch.

The native CLI exposes the same operation as `braidplane pipeline run recover
<run-slug> --project <project> --environment <environment>`, with
`--confirm-environment <environment>` for protected environments. JSON output
is the returned run record; `--output text` shows the recovery run, original
effect identity and sink replay decisions. A terminal failed recovery prints
its record and exits nonzero. Source-failure reruns use `pipeline run start`
after repair and evaluate current source data; recovery retains the failed
history and never substitutes a new evaluation. See the
[pipeline specifications](../docs-public/getting-started/pipeline-specifications.md#sink-replay-safety).

This endpoint is synchronous. A persisted failed recovery is returned as a run
record with its failure diagnostics. After a response timeout, inspect run
history and provider state before another attempt. Confirmed repeat-safe effects
are skipped with `skip_ledger_succeeded`; their completed ledger records stay
immutable. An unknown deterministic S3 overwrite can be confirmed by complete object
readback matching the prepared bytes, content type and user metadata. It cannot
start another writer; missing or different output keeps recovery blocked. For HTTP
`record_updates`, recovery reads each uncertain record and checks its ID
and mapped values. A mismatch blocks recovery. Core refuses to resend an
unknown `deduplicated_by_ledger` write or an attempted `unsafe` operation.
There is no force-retry or manual success-marking API.

The initial representative workflow uses row input and S3 JSON export with
`overwrite: true` and a key based on `runtime.sink.replay_identity`. Prerequisites
are retained, non-secret input checkpoints, unchanged saved operations and
provider target/serialization, and a documented deterministic overwrite
contract. Source/transform failures, missing or pruned checkpoints, event-input
runs without payload checkpoints, and sink runtime-input substitutions not
retained in the checkpoint are unsupported. Recovery refuses a missing sink
input rather than accepting new values or guessing a provider destination.
Pipeline file checkpoints privately pin complete encrypted input for the
organization's replay-checkpoint retention window, measured from checkpoint
creation (seven days by default); existing pins follow policy changes. For an unclaimed effect, a new live sink claim reads those original
bytes after recovery; a lost source claim is never revived. The association is
scoped to the original organization, project, environment and run, and stays out
of public JSON. Missing, expired or mismatched input is refused before creating
another run or dispatching a sink. File metadata alone grants no read authority. Existing metadata-only file
checkpoints cannot acquire recovery bytes through an upgrade; reconcile the
destination before starting a new evaluation.
Deleting or expiring the last referring checkpoint releases its file to ordinary
minute maintenance. Plan retained storage for every pinned input, including
completed runs; these bytes sit outside the 10 MiB checkpoint JSON allowance. Reconcile the destination before a new evaluation, which
reads the source again.
You can repair credentials through the existing datasource lifecycle. Changing
the operation or target starts a new evaluation, not recovery of the original
effect. No cross-system transaction is promised.

Eligible source/transform outputs are checkpointed before sink dispatch, using
the existing checkpoint store and organization retention policy. The complete
serialized pre-dispatch checkpoint, including plans and intermediate outputs,
is limited to 10 MiB. Event-input runs, runs with resolved environment secrets and outputs
that cannot be serialized are excluded from pre-dispatch retention. Existing
terminal checkpointing keeps its size behavior and value-based redaction.
Redacted outputs do not establish exact worker-loss repair inputs. A checkpoint-store failure stops
eligible dispatch. Missing, excluded, oversized or expired repair inputs require
provider reconciliation; a new evaluation reads sources again.

Worker-loss recovery preserves the platform failure and uncertain delivery in
the original run. It does not relabel that history as a sink failure or success.
Naturally idempotent S3 recovery requires `overwrite: true` and the same pinned
key, target and serialization. Sink values that change with `runtime.run.slug`
are refused for worker-loss repair; use `runtime.sink.replay_identity` instead.
Confirmed safe effects are skipped, while unknown
ledger-only and unsafe effects remain blocked by the effect ledger. This adds
no arbitrary mid-graph resume, queue policy change or exactly-once guarantee.

A row-input sink may set `empty_input_policy: skip` for an intentional
zero-row/no-change result or `reject` for unexpected empty data. `skip` records
`no_op`, creates no sink-effect claim, and makes no connector call. Input-contract
validation still runs first. Omission preserves connector behavior: SQL sinks skip empty rows,
while connector minimum-row checks remain in force elsewhere. Apply `reject`
when a missing source dataset must fail rather than silently skip delivery.
The policy applies to row payloads; a raw header-only CSV export remains an
intentional object write under its consumer contract. Row-key upsert,
deterministic object overwrite and append are distinct provider contracts.
BigQuery append and best-effort `insertId` suppression do not establish
exactly-once delivery.

## Decide whether to recover a supplier price export

Suppose a run updates two prices in PostgreSQL and overwrites a JSON object
in S3. The run failed after the upload started. Open the original attempt
and check each sink separately.

1. If PostgreSQL shows `confirmed`, compare both keys and prices with the
   intended batch. Eligible recovery skips that completed effect. Starting
   a new run can send the SQL again.
2. If S3 shows `unknown`, identify the original bucket and key. Check the
   object version history for a later writer. For an eligible deterministic
   overwrite, recovery reads the object and checks its contents and metadata
   without another PUT. If the object differs, preserve the newer version
   and resolve the discrepancy with its owner.
3. Check the source checkpoint before scheduling the next run. Even a
   successful sink recovery can leave the same prices in the next read.

If the worker stopped, wait for Core to establish that the attempt has
ended. A key built from the attempt slug can change during recovery. Use
`runtime.sink.replay_identity` when you design a repeatable export.

## Check an unconfirmed write

Use the original inputs and destination. Wait for any outstanding request
to finish. If only some writes took effect, identify the missing keys before
you plan a repair. Finding the expected data does not unlock a blocked run.

| Destination and operation | What to check before another write |
|---|---|
| PostgreSQL and MySQL statements | Compare keys, values and versions. Include trigger targets and generated IDs. A rejected statement can leave sequence gaps or audit rows even when the target is empty. |
| MongoDB insert, update, delete and keyed upsert | Inspect each affected key. A multi-document update can stop partway through. Repeating an increment can apply it twice. A delete filter can match new documents. |
| BigQuery append | Compare each input key and its row count. Check rejected rows separately. A repeated insert ID can still produce a duplicate. |
| Snowflake INSERT and MERGE | For an insert, account for the SELECT filter. For a merge, compare each key and value. A matching count alone cannot show whether a later update would be overwritten. |
| HTTP request and record updates | Check the endpoint's acknowledgement and the remote state for each record ID. A rejected reply can follow an applied update. Check downstream effects too. |
| HubSpot upsert | Look up every unique key, including rows missing from the reply. A batch can succeed for some records and fail for others. |
| HubSpot association and archive | Inspect the contact's companies or find the company ID in the recycle bin. A missing company alone cannot prove an archive. Both actions block replay once attempted. |
| FTP and explicit FTPS upload | Compare the final bytes. For a streamed upload, also check the run's temporary file. The rename can succeed before the reply is lost. |
| Git, GitHub and GitLab push | Check the branch history, file contents and hook effects. A rejected push can still trigger work outside the repository. |
| S3 object write | Check the key, bytes, content type, user metadata and versions. The overwrite check above applies only to eligible overwrites. |
| Sheets range update | Check the selected tab, coordinates and current row keys. After a sort, the same range can refer to different records. |
| Drive file creation or update | For creation, inspect the selected folder for duplicates. For an update, compare the selected file ID, version and contents. |
| Docs and Slides creation or text replacement | Look for a new file before creating another. Check the current text before repeating a replacement that could match again. |

Stripe supplies source rows only. Check the sink that received the invoices.
The [connector evidence record](../docs-public/connectors/support-levels.md#evidence-record)
lists the tested releases, credentials and fixtures. These checks do not
establish safe replay for an untested operation or provider.

## Hand off an interrupted PostgreSQL report

Receipt recovery is available only in the isolated qualification setup.
Public deployments cannot enable it yet. Ordinary SQL writes still require
the destination checks above.

Give a second operator the original run ID and environment, without the
first operator’s diagnosis. Use the synthetic `TestSelectiveReceiptRecovery`
three-row case in `service/pipelinesvc/e2e`. Ask them to predict the destination
contents before allowing recovery. Record their first decision, elapsed
time, hints needed and any missing evidence before sharing the answer below.
When MCP reports `diagnostics_truncated`, open the full run before deciding.
An omitted step tells you nothing about its delivery.

1. Open **Attempts & recovery** or read the run record. Record the executed
   version and original effect identity. The optional `postgres_recovery`
   list describes that attempt. Older runs without this evidence cannot
   establish that a missing step was unvisited.
2. The reply for `details` was lost. **Verification available** means the
   write could have committed. The **unvisited** reservation for `totals`
   has no dispatch. A failed pre-dispatch check is distinct from either
   outcome. An explicit empty input produces a no-op.
3. Inspecting the run or requesting an MCP review link reads no destination
   data. Verification reads receipts only. **Verify and resume pending writes**
   and the CLI `recover` command also request writes. They require execute
   access and any protected-environment confirmation. The server checks
   current ownership, permissions and retained inputs again.
4. With verifier access revoked, expect a blocked attempt and no total.
   Ask the destination owner to check access and the original evidence.
   If a receipt differs, stop and reconcile the destination. If the original
   checkpoint expired, reconcile every effect before considering a new run.
   Starting over reads current data and can repeat earlier writes.
5. After restoring access, check that recovery verifies and skips the existing
   detail report and writes only the missing total. For batch 1, expect
   three details (`0.01`, `0.02`, `0.03`) and a total of `0.06`, even though
   each source row now says `999.99`. Batch 0 retains its original detail
   and total of `7.77`. The original attempt stays failed.
