# Read-only Applications v1

Decision for Core #783 under #782. This is the contract for implementation.
It describes no shipped routes, storage or editor. A publication selects
what a member can ask to see. The server decides what that member can
read each time. A live report answers “what is there now?” Only a captured
result answers “what did this attempt write?”

## Who can do what

Use a signed-in member's session or personal access token within its scope.
Exclude anonymous, machine and delegated execution. Require current membership,
`projects:read` and `environments:read` on the exact organization, project
and attached environment for every server operation. Resolve stable IDs
within that scope before using any supplied selector. Sources and saved
queries remain organization resources. Only the project's approved bindings
for this environment can select them.

These are cumulative checks against the [Core permissions](../service/authorization/operations.csv).
The rows describe operations, not new built-in roles. Deny by default.

| Operation | Additional requirements |
| --- | --- |
| Discover or open | Active publication in scope. Return the public-to-members layout, safe labels and filter types only. |
| Start template, edit, validate | `projects:update`. Opening Git content also needs repository read authority. Validate references with the binding checks below. |
| Discover or bind dependencies | `datasources:read` and `queries:read` for each selected source and saved operation. For capture declarations also require `pipelines:read` on the producer. |
| Preview | Edit and binding checks plus the corresponding data checks below, against the validated draft instead of an active page. |
| Propose Git save | Edit and binding checks plus `datasources:read` on the repository source and exact [Git write authority](PROPOSAL_AUTHORITY.md). |
| Publish or roll back | `projects:update`, `environments:update`, environment protection approval, repository read, reviewed commit and all binding checks. |
| Unpublish | Same project, environment and protection checks as publish. Allow removal even if a dependency vanished. |
| Apply or refresh live | Open plus `datasources:read` and `queries:execute` for the bound reporting source and named read. |
| List or read captures | Open plus `pipelines:read` for the producing pipeline and attempt, `datasources:read` for every contributing source and destination, and `queries:execute` on contributing **read** operations. Require current access to the exact declared output through the active binding. Never require executing a sink. |
| Compare | Historical checks for each selected result independently. |
| Inspect evidence or definitions | Apply the linked operation's own checks. Run detail includes pipeline, trigger history and source checks. SQL requires `queries:read`. Git definitions require edit and repository read. |
| Export | Repeat every applicable data check and require explicit CSV enablement for the table and each column in the active revision. Default off. |

Export is a separate server decision. In v1 all authorized readers of an
export-enabled table can export its allowed columns. Git writers acquire
no business reads. Publication requires no query execution. A viewer with
execution alone receives neither SQL nor hidden schema or repository details.

Enforce these rules at HTTP entry, again before dispatch or queued work,
and before returning data. Filter lists before counting. Apply the same
rules to direct IDs, links, preview, refresh and downloads. Keep credentials
on the server. Never use an author's privileges as fallback.

| Synthetic request with all other checks passing | Expected outcome |
| --- | --- |
| Member of A opens A/test, lacks source read | Shell only. Deny Apply and CSV before dispatch. |
| A/test reader supplies B/test or A/prod result, even with separate access there | Reject scope mismatch. No rows, existence hint or source call. |
| Same slugs in another organization | Indistinguishable from unknown resource. No discovery, proposal, read or export. |
| Project access revoked after loading | Hide page and history, discard late responses and refuse old export handles. |
| From source revoked after capture, To still permitted | Omit From from discovery. Generic unavailable selection, no pair data or CSV. Allow To via a separate authorized single read. |
| Both results allowed, trigger history denied | Compare values. Omit run detail and unauthorized evidence links. |
| Git grant revoked after preview | Refuse save, retain local edits, leave active page unchanged. |

## From draft to active revision

1. Use one versioned definition in Git. Version 1 has one 12-column,
   48-row grid with up to 48 non-overlapping rectangles and stable unique IDs.
   Allow escaped Text, Metric, Table, categorical bar Chart with labels and
   table alternative, and Filter. Declare named reads, typed inputs, output
   names, types, nullability, units, grain and display formats. Bind by ID.
   Reject secrets, HTML, SQL, scripts, expressions and write actions.
2. Start from a template or exact commit. Keep edits in the session.
   Add, configure, move, resize and remove with visible focus and keyboard
   buttons or numeric position and size fields. Preserve focus in compact
   layouts. Offer undo, redo and a discard warning. No editing gesture reads
   business data. Viewers can adjust filters, swap selections, apply,
   inspect and export within their grants. They cannot change bindings.
3. CLI and editor use the same deterministic schema and server validation
   without executing reads. Check bounds, collisions, references, filter
   targets, paired attempts and known field types. Report component ID and
   field without suggesting hidden names. Open unknown versions or unsupported
   fields read-only and block save. Preserve IDs, meaningful order and
   typed bindings through normalized serialization. Reopening and saving
   unchanged must give the same normalized bytes.
4. Only explicit Preview runs reads as the author in the shared renderer.
   Bind responses to the draft digest. Discard outdated responses and
   preserve edits on failure. Show normalized diff, repository, path, branch
   and base commit. Confirm before writing a proposal against that base.
   Exclude preview rows, secrets and editor state. On conflict or rejection
   retain the draft for deliberate reload or reconciliation. Never force push.
5. Review through the repository's protected workflow. Save, merge and
   preview leave the page unchanged. Publish explicitly from an exact reviewed
   commit merged into the configured branch. Verify review and ancestry,
   validate again and reject unverifiable approval or missing bindings.
   Freeze repository ID, path, commit, normalized definition and digest,
   schema version, logical and resolved binding IDs, query revision and
   content digest, result contracts and metric revisions. Exclude credentials.
6. Atomically replace the active pointer for organization, project,
   environment and app ID only if its expected generation still matches.
   Record actor, time, target, old and new identity, generation and outcome
   without rows. Audit failures too. Unpublish clears the pointer. Rollback
   creates a new generation from a prior immutable snapshot after the same
   checks, including current compatibility. Conflicts and failures preserve
   the winner. Neither action rewrites Git, destinations or captured data.

At first exposure (#787), default the Applications control off across UI,
CLI and direct routes including the builder. Keep migrations and authorization
independent. Neither optional integration (#1007 or #1012) is required.

## One explicit read

Open without fetching rows. Apply or Refresh submits only declared values
and expected publication generation. Validate dates in the declared timezone
(inclusive, at most 31 days), categories against the allowed set, batch ID
against its type and run selectors against authorized attempts. Keep pending
filters separate. Resolve the active snapshot, current environment binding,
source identity, provider authority and credentials on the server. Allow
credential rotation for the same approved target and restricted principal.
Reject retargeting, changed operations, lost restrictions or missing bindings.
Require a validated new publication for drift. Never accept replacement
connections, query text or credentials.

Start with one approved PostgreSQL saved SELECT per live view. Reuse server
admission, cancellation and tighter execution limits. Bind typed parameters
through the driver. Require a restricted reporting role with access only to
approved relations and safe functions, a fixed search path and a read-only
transaction. Admit only a parsed, allowlisted single read. Reject unknown
constructs, modifying CTEs, locks, side effects and other adapters before
dispatch. If isolation cannot be established, refuse the read.

Use one statement snapshot and a total order ending in a unique key.
Derive every widget from the same complete result. Cap each request at
10 seconds, 1,000 input rows and 1 MiB of UTF-8 JSON row arrays combined
across selected outputs and sides. Bound the encoded response to 1 MiB too.
Detect overflow before release, including a possible extra row. Cancel and
discard on timeout, shape mismatch or overflow. Never page, silently truncate
or compute totals from a prefix. Narrow the filter and explicitly retry
(see [batch consistency](../docs-public/connectors/streaming.md#read-postgresql-or-mysql-rows-in-batches)).

Return publication generation, read and metric revisions, applied inputs,
observation instant in UTC and display timezone. Track request sequence
per viewer and page. Reject superseded generations and late responses.
Mark old data stale immediately on refresh and clear it on failure or denial.
Keep loading, empty, missing, partial coverage, denied, drift, overflow,
timeout, source failure and unavailable evidence distinct. Redact diagnostics.
Preserve null, signed integer minor units and currency. Never share cached
rows across callers.

For CSV verify an expiring server-authenticated receipt over caller, scope,
generation, filters, ordered pair if any, revisions, projected columns and
complete result digest. Reauthorize and repeat the bounded read. If anything
differs require refresh before download. Buffer the complete file under the
same byte cap. Use UTF-8, CRLF, quoted text with doubled quotes, unquoted
empty nulls and numeric signs. Prefix formula-like text including headers
with an apostrophe even after leading whitespace or control characters.
Never include hidden data or emit a partial file.

## What proves an attempt produced these rows?

A timestamp, equal totals, batch key or latest success proves no such link.
Live reads show observation time only. Run status, logs, counts, digests and
lineage can establish execution facts but cannot reconstruct overwritten
rows. Keep business rows out of diagnostics and Git. Only expose attribution
through a verified immutable capture and independent evidence checks.

Capture defaults off. First support a PostgreSQL reporting sink with explicit
keyed writes and a durable receipt in the same destination transaction.
Declare required output keys, projected columns and types, nullability,
unique row keys, grain, units and caps per result set. Reject unsupported
writers, ambiguous keys and undeclared columns in the projection. Bound
the whole set to 500 rows and 512 KiB, or lower declared limits, so two
sets fit the read input budget.

1. Stage the exact projected write payload privately and durably before
   dispatch. Require deterministic writes with matching returned keys and
   values. Key each receipt by organization, project, environment, pipeline,
   exact attempt, set and output key. Bind payload digest, count, schema
   digest, pipeline version, compiled operation IDs and each resolved
   operation digest separately. Store the source and binding identities
   needed for future authorization. Verify returned rows before commit.
2. Commit each output and its unique receipt together. Serialize retries on
   that key. Identical confirmed writes reuse the receipt. Conflicts fail
   closed. After a crash reconcile staging with committed receipts. Retry
   only after proving absence under the same lock and while the attempt
   remains valid. Unknown commit status blocks replay and publication.
   Never reconstruct rows from mutable destination tables.
3. Once the run succeeds and all required receipts match, atomically expose
   one immutable result ID per scoped attempt and set with capture time and
   manifest. Repeat finalization returns the same ID. Concurrent attempts
   have distinct IDs even for identical bytes. Failed runs, missing staging
   or incomplete confirmations yield no readable set. Destination commits
   can survive failure. There is no distributed transaction.
4. Expire rows seven days after capture. Allow earlier explicit deletion by
   a scoped member with `projects:update`, `environments:update`, `pipelines:update`
   and protection approval. Revoke reads immediately on deletion,
   expiry or parent removal. Purge rows and replicas under Core control
   within 24 hours, including abandoned staging after terminal failure.
   Keep only row-free tombstones and receipts for audit and replay protection.
   Restores must reapply deletions and expiry before serving. Destination
   business tables have their own lifecycle.

Resolve explicit attempt IDs only. For authorized selections distinguish
failed, missing, unverified, temporarily unavailable, expired and deleted.
Never substitute a live query. Bind each value to result ID, attempt,
execution and capture times, observation time, viewing publication and
metric digest. Label later computations separately from captured fields.
Require the pinned capture schema and metric revision. A layout-only
publication may reuse them. A changed formula cannot reinterpret history.

Compare only compatible producer, set, scope, batch, applied filters, grain,
currency, units, schema and metric definitions. Compute To minus From in
exact units. Align detail by stable key. Added or removed rows have a missing
side and no row delta. Nulls propagate. For authorized incompatible or
unavailable inputs explain the reason and suppress affected deltas. A
difference alone establishes no cause.

## Synthetic acceptance examples

These are expected outcomes for dependent implementations. Both pages use
the same components and need no custom renderer.

### Settlement Review

Bind batch and From/To Filters to captured lines and totals. Show net,
fees, matched difference and unmatched gross as Metrics. Use a Table for
events and a Chart for counts by event type. In the
[baseline fixture](../scripts/installation/settlement/expected.json),
batch-001 has two captures and one refund. In EUR cents the three gross
amounts are 10000, −1500 and 2500. Fees total 350, leaving €106.50 net.
Ledger amounts 10000, −2000 and null give differences 0, 500 and null.
Keep the €25 unmatched capture separate from the €5 refund discrepancy.
Exclude batch-002 even if its event IDs match.

A is baseline. B adds 100 cents to each linked ledger amount, giving
−100 and 400 cents difference. C fails the ledger read. D restores A under
a new attempt. Successful attempts keep net and unmatched gross unchanged.
After D overwrites the destination, B must still show its own rows.
Expected matched difference deltas in cents follow. A dash means failed
input, never zero.

| From / To | A | B | C | D |
| --- | ---: | ---: | ---: | ---: |
| A | 0 | -200 | — | 0 |
| B | 200 | 0 | — | 200 |
| C | — | — | — | — |
| D | 0 | -200 | — | 0 |

### Vending sales

Bind station, machine, provider and period Filters to one live report.
At North, schedule M1 and M2 for June 1 and 2, 2026 UTC independently of
imports. Provider P supplies M1 daily cents and counts by SKU. Provider Q
supplies M2 dated receipts with decimal EUR amounts and a day-close marker.
Normalize to machine, day and product with exact cents and distinct
transaction IDs for Q. Require complete reports before counting a day.
Replace a provider-machine-day atomically on correction. Ignore identical
reimports. Left join from the schedule and preserve day-level coverage.

| Machine | June 1 | June 2 |
| --- | --- | --- |
| M1 | Coffee 600 cents, 2 sales | Explicit zero report |
| M2 | One tea receipt €2.50 and close | No report |

Metrics show €8.50 and three transactions with partial coverage 3/4.
The Table shows M1 zero and M2 null on June 2. Chart product revenue
is coffee €6 and tea €2.50. Filtering to M2 on June 2 gives missing
coverage 0/1 with null totals. After a late closed €1 tea receipt arrives,
refresh M2 for June 2 to see €1, one transaction and 1/1 coverage.
Select both machines and both days at North and apply again. Expect
€9.50, four transactions and 4/4 coverage. Reimporting the same receipt
changes nothing. Selecting an unscheduled period gives an empty result.
