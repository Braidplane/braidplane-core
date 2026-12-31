# ADR: Verify PostgreSQL commits before resuming sink delivery

**Status** Proposed · 31 December 2026 · [Epic #1182](https://github.com/Braidplane/braidplane-core/issues/1182)
· [PostgreSQL evidence #1183](https://github.com/Braidplane/braidplane-core/issues/1183)
· [Selective recovery #1184](https://github.com/Braidplane/braidplane-core/issues/1184)

A settlement run wrote the comparison rows. PostgreSQL committed, the reply
was lost and Core stopped before writing the total. Running the pipeline again
could duplicate the details or compute a different total from newer data.

**Decision.** For an opted-in PostgreSQL sink, accept a matching receipt
committed with the business write as evidence of that transaction. Verify
uncertain writes before dispatching any remaining sink. Resume from the
original retained inputs. Missing evidence never authorizes a second write.

This is a design for future implementation. Today, follow
[operator sink recovery](PIPELINE_SINK_RECOVERY.md). Ordinary SQL writes with
an unresolved claim still require destination inspection.

## Scope of the first implementation

Support a full run with a pinned, compiled plan and replay-safe PostgreSQL
row sinks. Require explicit opt-in before the first attempt. Start with
reviewed, versioned templates for a single INSERT from the bound input,
including a grouped INSERT for totals. Bind the exact target, ordered columns,
expressions and parameter types. Reject SQL outside the allowlist before
dispatch. A leading INSERT keyword or a declared idempotency class is
insufficient. Require ordinary logged tables, trusted constraints and a
transactional write with no external effects. Exclude arbitrary SQL, multiple
statements, volatile functions, write-rewriting rules, business triggers,
foreign tables, nontransactional effects and cross-database writes.

Keep existing pipelines, historical unreceipted attempts, result capture,
S3, HTTP record updates and other connectors on their current paths. Do not
mix unsupported sinks into the first opt-in plan. Reject incompatible opt-ins
at validation. Preserve fail-fast execution, existing backfill behavior and
incremental checkpoint rules. A successful delivery does not itself advance
a source watermark.

[Result capture](PIPELINE_RESULT_CAPTURE.md) already locks an effect, checks a
keyed upsert's returned rows and stores a receipt. Its policy caps the set at
500 rows and 512 KiB. Reuse its transaction and locking pattern without
enabling business-row capture, relaxing those limits or inheriting its
retry-on-absence behavior. A receipt proves a past commit. It cannot certify
the current table contents, the correctness of a calculation or delivery
across systems.

## Identity and trust

Pin two separate values before dispatch. Store them with the original
effect and keep them stable through retries and recovery of a recovery.

- **Effect key.** Use a versioned namespace distinct from capture, an
  installation identity, immutable organization, project, environment and
  pipeline identities, the root replay identity and the logical sink step.
  Scope names alone can be reused. A clone must not share the writer namespace
  with a live original. A changed input must find the same key.
- **Evidence digest.** Bind the key, original version and plan, operation
  revision and SQL, binding revision, resolved database and table identity,
  destination generation, serialization version and actual typed call
  arguments including the complete input. Pin the destination independently
  before lookup. Changing hosts must never turn a conflict into a fresh effect.

Use SHA-256 over domain-separated, versioned, length-prefixed tuples. Encode
identifiers and text as exact UTF-8 bytes, counts and lengths as unsigned
64-bit big-endian integers and values with explicit type and null tags.
Preserve column, row and positional argument order. Sort named bindings by
UTF-8 key. Encode booleans as one byte, integers in canonical signed decimal
text and exact decimals as signed coefficient and scale. Distinguish absent,
null and empty. Reject duplicate names, lossy conversions, unsupported types,
unknown versions and inputs that cannot be retained exactly. Exclude the current attempt
ID, credentials and transient connection details. Never log inputs or
receipts. Pin test vectors before enabling the format.

The destination owner provisions a separate logged receipt table with a
unique effect key and non-null digest. Use schema-qualified names, fixed
object ownership and a trusted search path. Reserve DDL, update, delete and
truncate for the owner. The dedicated writer needs the approved business
grants plus receipt SELECT and INSERT. Use a SELECT-only verifier. Neither
role may be available to arbitrary authored SQL that could forge evidence.
Reject configurations without this separation. An untrusted writer or
administrator invalidates this trust model.

Retain receipts for at least as long as any claim, retained input, delayed
attempt or restorable backup can be used. Do not prune unresolved receipts.
Restore business rows and receipts consistently. Fence the old primary and
workers before resuming. Require a trusted binding to the authoritative
writable primary and continuous database history. A hostname, a replica or
an unchanged database name is insufficient. On restore, clone, failover with
possible data loss or uncertain continuity, quarantine old effects until the
owner verifies lineage. Never mint a new key to bypass a block.

## Transaction and locking protocol

A claim is Core's durable record that a logical sink write may have started.
A receipt is the destination's evidence that it committed. Only the first
dispatch can issue data modification statements (DML). Verification never
receives the business statement or a writer credential.

1. Authorize the exact operation and persist the scoped Core claim before
   sending business SQL. Commit that short Core transaction before waiting
   on the destination. Never hold a Core row lock across provider I/O.
2. On one connection begin READ COMMITTED. Take one bounded transaction
   advisory lock derived from the effect key. All cooperating writers and
   verifiers use the same mapping. Compare the full key, never the lock
   number. Read the receipt in a **separate statement after acquiring the
   lock** to obtain a fresh snapshot. Set lock and statement deadlines within
   the existing execution budget.
3. A matching receipt skips DML. A mismatch or failed lookup stops the
   attempt. Only the owner of a fresh, authorized first dispatch may proceed
   on absence. Under the destination lock recheck current ownership,
   authorization, target and write gate. Consume the single dispatch grant
   atomically in Core before business SQL. A redelivered request cannot
   reuse it, even after rollback. If any check fails, roll back.
   Execute the pinned statement, validate its result, insert exactly one
   receipt without overwriting conflicts and read it back in the same
   transaction. Roll back both on any failure before commit.
4. A lost commit reply leaves the claim unresolved. Verification uses a
   separate read-only transaction and a fixed lookup. It has no path to
   business SQL, receipt insertion or claim release. Release the destination
   lock before persisting a confirmation in Core. A crash between databases
   is recoverable by repeating the read.
5. Compare and set the original in-progress claim using its scope, immutable
   claim ID, expected digest and current recovery ownership. Bind the
   response to the request and original effect. Recheck authority and audit
   the transition. A stale response cannot confirm a replacement claim.
   Enforce one active recovery owner per root with a durable generation.
   Fence an expired owner before reuse. Recheck that generation on every
   claim and confirmation. A prior uncertain claim survives owner changes.
   On contention reload and validate the winner. Never transfer authority
   based on elapsed time.

PostgreSQL guarantees [transactional visibility](https://www.postgresql.org/docs/16/tutorial-transactions.html).
[READ COMMITTED snapshots](https://www.postgresql.org/docs/16/transaction-iso.html)
change between statements. [Advisory locks](https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS)
only coordinate cooperating clients. A lock cannot exclude a delayed request
that has yet to reach the database. [Standby lag](https://www.postgresql.org/docs/16/warm-standby.html)
can also hide commits. Even a locked negative lookup cannot prove an earlier
write will never arrive.

## Recovery path and compatibility

Keep the existing `POST …/runs/{run_slug}:recover` request, protected
environment confirmation, response and linked attempt history. The operator
authorizes recovery, including eligible writes. A verification-only operation
must never imply permission to resume. Keep a blocked write distinct from
permission to check its receipt. A persisted failed recovery can return a run
record. Clients must inspect its status.

| Boundary | Existing behavior and required change |
|---|---|
| HTTP and service | `RecoverPipelineRun` in `transport/http/pipelines.go` checks execute permission and request scope. `service/pipelinesvc/recovery.go` checks eligibility, protection, version and audit intent. Preserve these and the queue fence for terminal worker loss. Missing ownership evidence blocks recovery. |
| Runner | `Recover` calls `Replay` in `service/pipelineruntime/runner.go`. Resolve the original timeline, plan, target and every source and transform output without rereading sources. Extend sibling checks to preflight the complete plan before any new DML. |
| Runtime and ledger | `service/pipelineruntime/sink_runtime.go` claims or skips effects through `service/pipelinesvc/sink_effect_ledger.go`. The unique claim in `postgres/query.sql` already scopes replay identity, sink and idempotency key to the project environment. Add the guarded verification transition above. Never infer no dispatch from a missing snapshot. |
| Broker and executor | The query service builds a connector request. `service/executionbroker/broker.go` handles encrypted dispatch and executor validation. Its general `ReconcileOnly` flag is for S3 preparation. `result_capture.go` transports a separately validated result write. Define a distinct typed PostgreSQL verification request with no authored SQL or fallback to normal execution. Reject mixed modes and incompatible peers. Reauthorize at execution. |
| Connector | `connector/sql/postgres/result_capture.go` owns the existing transaction pattern. Keep database I/O there. Return only scoped, authenticated evidence or a bounded refusal. The server decides whether to resume. |

## Decisions during one recovery

First validate eligibility, retention, authority and ownership for the whole
plan. Acquire the root recovery fence before planning writes. Treat an
unvisited sink as pending only with a complete original plan, an intact
claim history and no live owner or outstanding dispatch for that effect.
For opted-in sinks, require a matching receipt even for a recorded success.
A missing receipt after success signals inconsistent history.

Then verify **all** uncertain effects. Persist valid confirmations even
if another sink blocks. No new business write may start while any required
effect remains unresolved. Recheck the plan and acquire each pending claim
atomically just before dispatch in the original order. Stop on the first new
failure. Preserve the failed run and record each decision and terminal outcome
on a linked attempt. Never expose restricted targets or business data.

These are proposed operator reasons. Keep existing error codes and historical
records readable. Clients without the new capability must fail closed.

| Evidence or test case | Decision and operator reason |
|---|---|
| Confirmed replay-safe effect with consistent evidence | Skip. “Write already confirmed.” |
| Explicit empty-input no-op | Preserve without a claim. “No rows to write.” |
| Uncertain claim and exact trusted receipt | Confirm once and skip. “Destination confirmed the original write.” |
| Missing receipt, late commit, lock timeout or inaccessible table | Keep blocked. “Cannot confirm the original write. Check the destination.” |
| Changed digest, operation, target or database history | Refuse. “Write evidence differs from the original run.” |
| Never dispatched with intact history, or a proven pre-dispatch release | Claim once from retained inputs. “Ready to deliver.” A competing claim forces reassessment. |
| Uncertain legacy effect, unsafe sibling or incomplete history | Refuse. “Cannot establish safe delivery for every sink.” |
| Missing, expired, oversized, redacted or incomplete retained output | Refuse. “Original repair inputs are unavailable.” Never substitute current data. |
| Active owner, missing worker fence or stale attempt | Refuse. “Previous writer may still be active.” |
| Revoked access, missing environment confirmation or unavailable audit | Refuse before dispatch. Preserve existing permission and audit errors without revealing destination details. |

Treat this table as a test matrix. Assert provider calls, durable state,
audit history and independent destination contents for each row. Interrupt
again after confirmation and after the next commit. Recovery of either
attempt must use the same root identity. Concurrent callers may verify twice
but only one may acquire a pending claim. If a writer disappears after
claiming and before dispatch, accept only positive evidence or an existing
proven pre-dispatch release. This deliberately sacrifices automatic progress
when the outcome cannot be established.

## Evidence and limits

Local Linux ARM64, PostgreSQL 16.15, Core
[50a37400f](https://github.com/Braidplane/braidplane-core/commit/50a37400fde27d1369fb33341415a9ed7982755a).
All inputs were synthetic. Each experiment answers a different question.

| Experiment | Observation |
|---|---|
| Ordinary Core settlement pipeline | Interrupt the first sink's writer at PostgreSQL's synchronous replication wait after the local commit record. A separate reader found 10,000 details and no total. The run reported an uncertain write. Recovery returned a failed attempt and left the effect in progress. |
| Checkpoint and recovery control | In a second build, record only the byte length immediately after the runner marshals the checkpoint. The full pre-dispatch JSON was 3,163,870 bytes against 10,485,760 allowed. Change the live source, issue two concurrent recover requests and recover one failed recovery. All three stopped at the original sink. Statement counters stayed at one detail insert and zero total inserts. Removing the original checkpoint produced HTTP 404 with no more writes. |
| Existing PostgreSQL capture adapter | A temporary Go test called `Connector.captureWrite` against a separate fixture table. A matching commit was reusable. A bad returned projection rolled back both rows and receipt. Two writers for one key issued one insert. A lost commit reply returned uncertainty and a verification-only read reused the receipt. Wrong digest, absent receipt and revoked SELECT produced no new DML. This exercised the adapter directly, outside the broker. |
| SQL prototype | With a pinned copy of three rows and symbolic digests, two clients verified a committed detail receipt and raced to write the unvisited total. The counters recorded one insert per report. Independent readback matched the original values after source mutation. A mismatched digest blocked before DML. A plain read missed an open writer's receipt, a bounded lock timed out and the receipt became visible after commit. |

The measurement covers one row shape and plan. An opt-in run must retain the
complete serialized checkpoint before the first write or fail before dispatch.
Repeat the size check with the final compiled and deployment plans. The
existing capture limit is independent of this checkpoint budget.

For regression coverage run the short tests in `pkg/connector/resultcapture`,
`connector/sql/postgres`, `service/pipelineruntime`, `service/pipelinesvc`,
`service/executionbroker` and `transport/http`. In particular,
`TestRunner_RecoverySkipsCompletedSiblingAndReconcilesLostAcknowledgement`
uses an S3 fixture. It does not qualify PostgreSQL.

### Required before enabling ordinary writes

[Contract #1185](https://github.com/Braidplane/braidplane-core/issues/1185)
must pin identity and eligibility. [Connector #1186](https://github.com/Braidplane/braidplane-core/issues/1186)
must run commit, rollback, conflict, concurrent writer, lost reply and denied
lookup tests through the broker and executor. A receipt-enabled write must
carry no executable fallback statement for older peers.
[Recovery #1187](https://github.com/Braidplane/braidplane-core/issues/1187)
must test revocation between verification and dispatch, worker loss before
and after commit, retention expiry and restart at every durable transition.
[Operator guidance #1188](https://github.com/Braidplane/braidplane-core/issues/1188)
and [qualification #1189](https://github.com/Braidplane/braidplane-core/issues/1189)
must prove the public action finishes only the missing total, with no second
detail write or source read. Include restore, failover, mismatched versions,
expired evidence, prior batches and regressions for existing recovery paths.
The proposed ordinary-sink protocol has not passed these gates.

## Alternatives

- Reading business rows can verify current content for a constrained
  overwrite. Rows can change or predate this transaction. Counts, a primary
  key or an upsert cannot identify which attempt committed.
- A single database statement can commit details and totals together. In
  the settlement control both reports survived the lost reply, but Core still
  could not confirm the transaction. Keep atomic grouping separate.
- Running independent siblings after failure can publish a total without
  details. It changes scheduling and provides no commit evidence. Keep
  operator recovery separate from branch continuation.
- Logging a receipt in Core after the destination commit leaves the same
  failure window. Manual success flags and retries based on absence bypass
  the evidence requirement. Revisit negative proof only with a separate
  protocol for late writers, lost history and destination fencing.

## Implementation record for #1185

The compiler now reserves two receipt templates. Deployment, execution and
replay remain disabled. No writer, verifier, new credential or automatic
reconciliation is installed. Omit `postgres_receipt` for current pipelines.

This synthetic sink illustrates the internal contract for a query or transform
that returns currency followed by amount.

```yaml
kind: sink
slug: totals
sink:
  input: comparison
  data_source_ref: reports
  operation_type: sql
  postgres_receipt: grouped_sum_v1
  operation_inline: {schema: settlement, table: totals}
  idempotency_class: deduplicated_by_ledger
  input_contract:
    name: amounts
    representation: rows
    fields:
      - {name: currency, type: string, required: true}
      - {name: amount, type: decimal, precision: 38, scale: 2, required: true}
```

- `insert_v1` inserts each row in contract order. `grouped_sum_v1` groups by
  all preceding columns and sums the last decimal column under its original
  name. PostgreSQL SUM ignores nulls and returns null for an all-null group.
  The owner must provide compatible target types and nullability.
- The only positional argument is the complete JSONB array of rows. The
  compiler quotes restricted identifiers and freezes the exact statement
  in `receipt_operations`. There is no authored SQL fallback, saved sink,
  additional parameter, config or optional field. Each field must be present.
  V1 accepts text, booleans, signed 64-bit integers and exact decimals at the
  declared scale. A nullable field can hold an explicit null.
- All sinks must opt in. Incremental sources, run inputs, artifact handoffs
  and environment secret references are excluded. The initial caller must
  supply a fully retained, unredacted checkpoint, immutable installation and
  tenant IDs, original version and root, and trusted PostgreSQL identities
  for each step. Missing inputs or a checkpoint over 10 MiB block preparation.
  The result-capture policy and limits are independent.
- Checkpoint envelope v2 stores the original scope and three SHA-256 values
  per step. The key identifies the effect. The target binds the physical
  data source, binding revision, configuration digest, database, relation and
  generation. Evidence binds both hashes, the deployment digest (including
  the compiled plan), original version, template, SQL and typed rows. The
  fixed vector in `pkg/pipeline/postgresreceipt/identity_test.go` defines v1.
  Recompute against authorized original scope and current owner facts before
  lookup. Legacy envelopes have no pins and cannot be verified.

### Destination owner checklist before activation

1. Provision a separate logged table in the same database under a dedicated
   owner. Reserve `braidplane_receipts.effects_v1` with `effect_key bytea
   PRIMARY KEY` and `evidence_digest bytea NOT NULL`, each exactly 32 bytes.
   Decode the hexadecimal pins before binding. Core performs no runtime DDL.
2. Deny public access. Give both roles database CONNECT and receipt schema
   USAGE. Grant the isolated writer receipt SELECT and INSERT plus business
   schema USAGE and INSERT on the approved columns. Grant the verifier only
   receipt SELECT. Neither role may own the objects, inherit broader grants,
   create objects in the search path or be reachable through authored SQL.
3. Before enabling a binding, verify the primary, object identities, owner,
   effective grants, logged tables, trusted constraints and absence of external
   effects as described above. Recheck under the transaction lock in #1186.
   The compiler cannot attest to a live database.
4. Back up and restore rows and receipts together. Keep unresolved evidence
   indefinitely and resolved evidence through the last usable backup, delayed
   attempt and recovery window. Fence old workers and writers after a restore.
   Change generation on uncertain continuity and quarantine prior effects.
   Never fall back to an insert on a missing or mismatched receipt.

## Implementation record for #1186

The execution broker has separate first-write and verification requests.
Both carry the original claim, generation, pins and a fresh request nonce.
Only the writer resolves retained rows and recompiles the restricted template.
The verifier uses a separate role, a read-only transaction and a fixed lookup.
Neither request carries SQL or credentials. A reply for another request cannot
confirm a write or prove it was never dispatched.

Both operations lock the same effect at READ COMMITTED, then read the full key
in a new statement. The connector caps the transaction at 10 seconds, lock
waits at 2 seconds and statements at 8 seconds, subject to the caller's earlier
deadline. The writer spends its grant in Core before issuing the insert.
A rollback does not restore that grant. A missing receipt leaves verification
unresolved. A lost commit reply requires a separate check.

Production execution remains disabled. The disposable PostgreSQL test supplies
the worker authority and a single-use grant. The recovery service must still
bind those checks to durable ownership, permissions, approved destination
history and audit, and conditionally record confirmation after verification.
Destination qualification and the owner checklist remain prerequisites.

## Implementation record for #1187

The existing recover action can now use a receipt policy when explicitly
installed on the runner and trusted executor. Deployment of opted-in plans
remains disabled. There is no public setting to turn this on.

Migration 90 extends the sink ledger. An initial run reserves every sink
together before the first write. The initial plan must place all sources and
transforms before the first sink in execution order. Interleaved plans fail
before source execution so the scheduler never has to reorder steps.
Each reservation has an immutable claim ID,
effect key, target and evidence digest. A missing row is never interpreted
as pending. Earlier ledger rows remain on their existing paths.

The runner requires the original retained checkpoint even when recovering a
later attempt. It keeps the original replay identity, reuses all upstream
outputs and leaves incremental checkpoints alone. The HTTP permission check,
run admission and environment confirmation are repeated at provider boundaries.
The policy must independently resolve current owner and destination facts,
authorize each operation and persist required audit records in the same Core
transaction as the transition. A policy failure blocks dispatch.

A short transaction locks the root checkpoint and the complete claim set.
Only a durably failed previous owner can be replaced. A running, successful
or missing owner blocks takeover. Worker loss still requires the existing
queue fence. A takeover increments the generation and closes any old write
grant. It cannot authorize another insert for an in-progress claim.

Verification checks both in-progress and successful effects before returning
a dispatcher. Each matching receipt is confirmed independently under the
current generation. If any verification fails, the attempt stops before new
writes. Only a pending reservation can become a first write. The worker spends
its grant before destination DML. Empty no-op inputs remain unwritten.

The disposable broker test uses an explicit synthetic policy and independent
PostgreSQL databases for Core and the destination. Production credential and
policy composition, operator guidance and public-action qualification remain
prerequisites for activation.

## Local qualification for #1189

The fixture extends Core `424ab1cb091b23df50aa664dccad4f9af30f3be5`
with the service option and tests in this change. Run the commands at the
revision containing this record. The local ARM64 run used PostgreSQL 18.6,
pinned by [the fixture catalog](../pkg/testutil/containerfixture/fixture.go)
to `sha256:edb0c08dc33befd0262ab3b5cf1c4f3f8cfd8b09e88c05b45adee29d6761ddb6`.
Use disposable Docker fixtures with no external database settings.

```sh
bash scripts/go-toolchain.sh test -race -v -count=1 ./service/pipelinesvc/e2e -run '^TestSelectiveReceiptRecovery$'
bash scripts/go-toolchain.sh test -race -count=1 ./service/executionbroker/e2e -run '^TestPostgresReceiptAcrossWorkers$'
```

The runner reads a synthetic payments table once. The broker executes the
detail insert and receipt transaction, then the submitting client loses the
encrypted reply. A separate connection checks every detail and observes
zero new totals. The fixture changes all source amounts to 999.99, replaces
the executor poller and uses the registered HTTP recovery route in process.
The test supplies a session principal, fixture admission, a query adapter and
a trusted binding policy. The handler uses database-backed authorization.
An event test producer persists required events directly. Both the request
and terminal security audit events must identify the operator, original run,
new attempt, executed version and pinned inputs.

| New details | Original grouped total | Pre-dispatch JSON bytes | Limit in bytes |
|---:|---:|---:|---:|
| 3 | 0.06 | 11,291 | 10,485,760 |
| 10,000 | 500,050.00 | 390,578 | 10,485,760 |

These sizes cover this two-column fixture, including its plans and retained
outputs. Wider rows or more intermediate outputs can exhaust the budget.
The test serializes the checkpoint at the store boundary. It checks the
original rows as a multiset and the exact sum independently of Core.
Each report spends one dispatch grant. PostgreSQL sequences count attempted
rows even on rollback. The previous batch remains at 7.77 in both tables.

- The public action refuses a database copy with a different identity and
  generation before verification. Removing execute permission returns 403.
  Repeating recovery after success cannot write again. Removing the retained
  checkpoint exercises the missing-input path and returns 404.
- The three-row case also races a second runner against verification, denies
  audit and interrupts recovery between verification and dispatch. Revoking
  receipt SELECT keeps the total pending. After restoring access, the public
  action can recover the failed recovery using the original identity.
- The broker suite separately interrupts a PostgreSQL COMMIT reply, forces a
  rollback, checks a conflicting receipt, races duplicate writers and holds
  a late commit past the first verifier timeout. A missing receipt gives no
  permission to insert.

The fixture drops its databases and roles and stops its workers. The tests
exercise local correctness only. A database copy models changed history.
They do not certify physical failover, the production credential policy,
real session login, a timed human handoff or throughput. Public deployment
of receipt plans remains disabled.

The same local race-enabled regression pass covered result capture
(`TestTerminalCapture`, `TestPostgresPreviewBroker`), S3 worker loss
(`TestWorkerLossNativeCrashRehearsal`) and ordinary PostgreSQL execution
(`TestConnector_Execute`, `TestConnector_ExecuteNativeInputWriteCounts`,
`TestPostgresRetainedSQLStream`).
