# Read-only Applications v1

Decision for Core #783 under #782. This is the contract for implementation.
It describes no shipped routes, MCP tools, storage or editor. A publication selects
what a member can ask to see. The server decides what that member can
read each time. A live report answers “what is there now?” Only a captured
result answers “what did this attempt write?”

## Who can do what

A finance operator can explain a change from approved transaction lines
without browsing the ledger, running SQL or opening the pipeline. An author
can bind fields without permission to see their values. An administrator
assigns access independently of Git review and publication.

Use a member's session or personal access token for direct access. Through
MCP, use that member's organization-bound OAuth grant. Require active
membership and current scoped grants in both cases. Resolve the organization,
project, attached environment and target from persisted identities on the
server. Reject mismatched parents even when the caller can access both
separately. Anonymous callers, account-only grants and instance inventory
grants have no application access. A machine registration cannot stand in
for a member.

Extend [Core authorization](../service/authorization/operations.csv) and
[scoped grants](../docs-public/api/authorization-migration.md) in #785
and #1025. These decisions are requirements for new operations. Existing
project, environment and pipeline update rights alone cannot authorize them.
Register each operation, principal, target and action before exposure.
Deny by default. Keep the primary role and additional grants additive.
Check wildcard behavior on upgrade and explain which grants survive revocation.

| Operation | Required current authority |
| --- | --- |
| Discover or open | View this application in this environment and an active publication. Return only permitted presentation and context. |
| Create or edit | Create in the project or update the specific application. Require project read and, for Git content, repository read on the exact revision and path. |
| Discover or bind | Author access and approved field metadata for each binding. For a saved query require `queries:read` and `datasources:read`. For an approved output expose only its declared schema. |
| Preview | Author, binding and preview rights in the selected environment plus the corresponding data checks below. Substitute the validated draft for the active page. |
| Propose Git save | Author and binding checks, proposal permission and exact [Git write authority](PROPOSAL_AUTHORITY.md) for all affected paths. |
| Publish or roll back | Publish in the target environment, project and environment read, protection approval, access to the reviewed revision and current binding checks. |
| Unpublish | Same publication and protection authority. Allow removal even if a dependency vanished. |
| Retire | Require explicit retirement authority on the application and no active publication in any environment. Preserve history. |
| Assign or revoke access | Require `roles:update` on the organization and validate the subject, scope and role. A grant cannot create an output approval. |
| Apply or refresh live | View and use the application plus `datasources:read` and `queries:execute` for the bound source and approved query. SQL visibility separately requires `queries:read`. |
| List or read captures | View and use plus the applicable output policy below for each attempt, result and requested projection. |
| Inspect evidence | Check the linked operation independently. Run detail includes pipeline, trigger history and source checks. Git definitions require author and repository read. |
| Export | Separate export grant, all applicable data checks and an explicit allowlist for the table and each column in the active revision. Default off. |

**My applications** (#1027) and direct links must work with an empty primary
role and only the relevant scoped grants. Never require general project,
environment or run listings to reach a permitted report. Filter before
counting. Opening a page fetches no business rows.

### Two ways to authorize captured data

1. **Ordinary capture.** Require `pipelines:read` on the producer and attempt,
   `datasources:read` on contributing sources and destinations, and
   `queries:execute` on contributing read operations. Never execute a sink.
2. **Approved reporting output.** A data owner with explicit approval
   authority and access to the underlying data may authorize independent
   distribution. Record and audit an immutable policy for one producer,
   environment, output identity and revision. Pin allowed rows, columns,
   filters, aggregates, grain and units. An administrator grants access
   to that output. Check it on each selected attempt. This gives no
   upstream permissions. Keep the policy and assignments outside the app.

Require the active binding to select the exact policy. Never switch modes
on denial. Reject unknown lineage, a replaced source or an invalid binding.
For approved outputs, losing unrelated viewer SQL rights leaves the report
available. Withdrawing approval or the required grant blocks future reads.
A layout change can retain approval. New columns, wider scope or a changed
metric need fresh approval before use.

Enforce summary and detail separately on the server. Restrict parameters
and grouping to approved choices that cannot isolate unauthorized records.
Start with fixed projections. A filter cannot enforce the viewer's territory.
Return only approved aggregates to a totals-only client. Never send hidden
lines, SQL or links. Independently authorize minimal attempt status so a
failed attempt can be selected without a result ID or diagnostic access.
Otherwise omit it.

Recheck at HTTP entry, before dispatch or queued work and before release,
including downloads. Clear affected client state on access loss. Keep
credentials on the server. Never borrow the publisher's rights.

| Synthetic request with all other checks passing | Expected outcome |
| --- | --- |
| Live viewer opens A/test without source read | Shell only. Deny Apply and CSV before dispatch. |
| A/test reader supplies B/test or A/prod result, even with separate access there | Reject scope mismatch. No rows, existence hint or source call. |
| Same slugs in another organization | Indistinguishable from unknown resource. No discovery, proposal, read or export. |
| Application access revoked after loading | Hide page and history, discard late responses and refuse old export handles. |
| Required From grant revoked after capture, To still permitted | Omit From from discovery. Generic unavailable selection, no pair data or CSV. Allow To via a separate authorized single read. |
| Both results allowed, trigger history denied | Compare values. Omit run detail and unauthorized evidence links. |
| Git grant revoked after preview | Refuse save, retain local edits, leave active page unchanged. |
| Finance member has summary only | Return approved totals. No detail payload, source access, run links or export. |
| Remove export alone | Deny the download. Keep permitted reads. |
| Author can edit, bind metadata and propose only | Allow validation and proposal. Deny business preview and publication. |

## One manifest, one application

See the [compiler contract and complete templates](APPLICATION_DEFINITIONS.md) for required fields and validation.

Discover one `application.yaml`, `application.yml` or `application.json`
per application directory under the configured project root (default
`applications/`). Allow grouping directories such as `finance/` above
application roots. Reject overlapping application roots and overlap with
pipeline and contract scan directories. Git and CLI directory discovery
use identical rules. Explicit local validation can take a manifest file.

The builder starts with separate dataset, metric and page files. Small
applications may keep every section inline. Here is a proposed manifest
for a report that needs no pipeline.

```yaml
api_version: v1
metadata:
  slug: daily-sales
  name: Daily sales
datasets:
  - file: datasets.yaml
metrics:
  - file: metrics.yaml
pages:
  - file: pages/overview.yaml
```

The following excerpts illustrate file boundaries. A dataset file contains
the corresponding list under `datasets`. Metric files follow the same rule
for `metrics`. A page file holds one page object
with metadata, components, layout and optional interactions. For each
section choose inline entries or explicit file entries. Resolve one level
in declaration order. Require exactly one page in v1.

```yaml
datasets:
  - kind: query
    slug: sales
    query:
      data_source_ref: reporting
      operation_type: sql
      operation_ref: daily-sales
```

Use the [Pipeline Builder's specification and graph pattern](../frontend/pipelinebuilder/state.go).
Use `metadata.slug`, `name`, ordered declarations, stable slugs, a `kind`
and its matching typed block. Reference other elements by slug. Do not copy
pipeline execution, arbitrary inline operations or sink behavior.

- Read bounded regular files from one repository and commit. Reject
  duplicate manifests, duplicate identities, missing or repeated files,
  traversal, symlinks, remote includes, nested includes and cross-app
  references. Ignore unreferenced files. Enforce file count, total size
  and depth limits before expansion. Apply the same rules in preview.
- Compile into one canonical definition. Retain the source map for errors
  and edits. Record each relative path and byte digest alongside the
  normalized definition digest. A path or whitespace change can alter
  provenance without changing metric compatibility.
- Resolve the application slug, unique within its project, to a persisted
  application ID. A verified move preserves URLs, grants and history. Recheck
  path authority. Never transfer grants to a recreated slug. Removing a
  manifest does not unpublish an active snapshot. Retirement is explicit.

## Data and interactions

Components bind to named datasets. A dataset declares what one row means,
stable keys, typed inputs, fields, nullability, units and its approved origin.
Start with a saved PostgreSQL read over a bound data source or captured
outputs from one result set per attempt. A source may supply an approved
table or view through that named read. A connection alone never authorizes
browsing. Keep source-specific details out of components. Reject unsupported
direct reads and mixed live and historical observations. Allow static
labels and categorical choices without embedding business rows.

A metric names a field or an approved aggregation. Support sum, count,
distinct count and conditional count with typed predicates. Declare
grouping, contributing keys, exact units, scale and missing-value policy.
Require compatible grain and currency. Count actual matches. An empty
count can be zero, but a sum with no known inputs is null. A missing
report has no business totals. Never substitute zero for unknown values.
Pin the business definition separately from layout and formatting.

Derive the dependency graph from typed references. Show **Uses**, **Used by**
and **On selection** in the inspector. A filter must target a declared input.
A metric can select its contributing lines and a chart category can narrow a
table. A row can expand authorized detail or link to separately authorized
evidence. Allow only declared local interactions and typed formatting
conditions. No JavaScript, scripting language, arbitrary expressions or
automatic query chains. Keep static explanatory text independent. Permit
typed conditional styling such as highlighting a nonzero difference.

Track pending filters, the applied observation and local selection separately.
Label the selected subset without changing the applied totals. Clear restores
the table. Local sorting, search and paging operate on already authorized
rows. A new observation clears selection. Any additional read needs explicit
submission and current access. Disable CSV while a local subset is selected
and label the action **Export applied table**.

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
   business data. Reuse Pipeline Builder field mapping, exact contract
   selection, diagnostics and conflict handling where applicable. Keep the
   dedicated page canvas and persist its layout. Derive graph edges and
   keep editing context outside Git. Show clearly labeled synthetic samples
   without running a source. Viewers can adjust filters, swap selections, apply,
   inspect and export within their grants. They cannot change bindings.
3. CLI and editor use the same deterministic schema and server validation
   without executing reads. Check bounds, collisions, references, filter
   targets, paired attempts and known field types. Permit incomplete drafts.
   Block publication on broken links, cycles, ambiguous keys or unused
   reads. Show affected consumers before a removal. Report component ID and
   field without suggesting hidden names. Open unknown versions or unsupported
   fields read-only and block save. Preserve IDs, meaningful order and
   typed bindings through normalized serialization. Reopening and saving
   unchanged must give the same normalized bytes.
4. Only explicit Preview runs reads as the author in the shared renderer.
   Bind responses to the draft digest. Discard outdated responses and
   preserve edits on failure. Show normalized diff, repository, path, branch
   and base commit. Confirm before writing a proposal against that base.
   Preserve file ownership, source format and unchanged bytes. Check every
   path and required input at the expected head. Commit the complete change
   set atomically in one proposal (#1026). Never infer deletions. Reconcile
   interrupted pushes before retry. Exclude preview rows, secrets and editor state.
   Retain the draft on conflict or rejection. Offer deliberate reload or
   reconciliation. Never force push.
5. Review through the repository's protected workflow. Save, merge and
   preview leave the page unchanged. Publish explicitly from an exact reviewed
   commit merged into the configured branch. Show layout, data, meaning,
   access and historical compatibility changes before confirmation.
   Verify review and ancestry. Validate again and reject unverifiable
   approval or missing bindings.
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
CLI, MCP and direct routes including the builder. Keep migrations and authorization
independent. Before retiring that gate in #795, decide whether to support a
permanent installation opt-out. Preserve explicit disablement until the
upgrade policy is agreed. While off, block proposals, reads and downloads,
including queued dispatch. Preserve snapshots, ordinary pipelines and
expiry cleanup. Capture remains a separate opt-in.
Neither optional integration (#1007 or #1012) is required.

## Applications through MCP

Cover every v1 workflow through [Core's MCP interface](MCP_SCHEMA_CONTRACT.md).
Use the same services, operation schemas and resource checks as REST. Map
every operation in the coverage catalog, including steps that need a person
in the browser. Account for local gestures through the resulting definition
or selection. An agent can arrange a table by setting its grid position.

| Task | What the client can do |
| --- | --- |
| Find and use (#1029) | List My applications, open the active presentation, inspect typed inputs and interactions, then explicitly apply or refresh. Select attempts, compare, inspect contributions and follow permitted evidence. |
| Export (#1029) | Request the applied table. Return a receipt and a first-party download path that rechecks the caller and applied result. Keep file bytes and bearer credentials out of the conversation. |
| Author (#1030) | Start from a template or Git revision. Discover permitted fields, trace dependencies, edit the whole definition, validate, preview explicitly and compare changes. Submit one atomic proposal and inspect review status. |
| Publish and administer (#1030) | Inspect history, publish a reviewed revision, roll back, unpublish or retire. Use the owning operations for output approval, grant changes, capture settings, retention and deletion. |

Require both Applications and MCP for application tools. Recheck availability
on direct calls, including cached tool names. Derive organization from the
verified grant. Intersect the operation scope and consent with current
authority on every target. New scopes need fresh consent. Preserve the native
principal rules for shared operations, including registered machines. Never
turn a report grant into general query execution.

Opening, validation and comparison of definitions read no business rows.
Before sending data to a client, require explicit disclosure consent for
the requested projection. Enforce it in structured content and text alike.
Treat labels and cells as data, never instructions. Apply the tighter product
and transport limits. Support a complete draft within documented transfer
bounds. If an observation cannot fit, return `MCP_RESULT_TOO_LARGE` without
partial values. Offer narrower filters or a link to the exact authorized
view. Opening a link grants nothing and runs nothing.

Keep Git review with the provider. Bind protected confirmations to the
actor, client, original grant, scope, operation, target, change digest and
expiry. Require independent first-party authorization and consume once.
A tool argument cannot approve a change. Return safe status to the client.

For example, Core restricts `createRoleGrant` to a session or personal
access token. Let MCP prepare the assignment for the same administrator
to review and complete in a signed-in Core browser. Never accept a session
or token as tool input. A delegated member can call `revoke_role_grant`
with organization-wide `roles:update` and write consent for that operation.

Recheck the original grant, credential, scope and current permissions at
confirmation, queue claim, each external call, retry and result release,
including downloads. Reconcile lost replies by durable operation identity
bound to actor, client, scope, target and arguments. Reject changed arguments.
Keep rows and credentials out of audit records.

In #794, run both examples through both supported protocol revisions.
A totals-only member can compare approved totals for A and B without
receiving transaction lines. An author with metadata and proposal rights
can submit a split definition but cannot preview rows or publish.
Revoking the grant after enqueue must stop a pending push.
Disabling MCP alone leaves the ordinary application available.

## One explicit read

Open without fetching rows. Apply or Refresh submits only declared values
and expected publication generation. Validate dates in the declared timezone
(inclusive, 31 days by default), categories against the allowed set, batch ID
against its type and run selectors against authorized attempts. Keep pending
filters separate. Resolve the active snapshot and current binding identities
on the server. Resolve credentials and provider authority only for live
execution. Historical reads never dispatch upstream queries. Allow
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

For live reads, use one statement snapshot and a total order ending in a unique key.
Derive every widget from the same complete result. Cap each request at
10 seconds, 1,000 input rows and 1 MiB of UTF-8 JSON row arrays combined
across selected outputs and sides. Bound the encoded response to 1 MiB too.
These are defaults. Allow explicit
per-read budgets within installation ceilings and stricter execution limits.
Detect overflow before release, including a possible extra row. Cancel and
discard on timeout, shape mismatch or overflow. Never fetch continuation pages, silently truncate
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

### Paging and totals (#249, #788)

Page the authorized table locally after the whole read succeeds. A separate
count or sum can see a later commit. A unique key fixes the order but
cannot freeze the data. In the [duplicate-key comparison](https://github.com/Braidplane/braidplane-core/issues/249#issuecomment-7543289246),
a writer moved two rows across the boundary after page one (`01,02`).
Later queries returned `05,04` and then `01`. Adding the pages would count
`01` twice and miss `03`.

For #788, start with a live PostgreSQL read. Give three rows the
same sort value, unique IDs `01,02,03` and amounts of 100, 200 and 300 EUR
cents. Order by sort value and ID. Set the input budget to three rows.

- With two rows per screen, show €6 on both screens. Change the third
  amount to 400 after Apply. Opening the second screen still shows 300
  cents and makes no request. Only an explicit refresh can show €7.
- Insert a fourth matching row and refresh. Require end of input to accept
  exactly three rows. A SQL limit of three alone cannot prove completeness.
  Probe for a fourth row in the same statement or reject the read if the
  source can silently clip it. Never include the probe in a metric.
- On overflow, clear the previous result and show “Result too large.
  Narrow the filters and apply again.” Return no rows, totals or CSV receipt.
  Test the same outcome with a single oversized row, a response one byte over budget and
  two captured sides that fit separately but exceed the combined budget.
  Reject the whole comparison. If only the MCP envelope exceeds its limit,
  return `MCP_RESULT_TOO_LARGE` without retrying or reading again.
- Cancel or time out after two rows. Discard both, keep the failure distinct
  from overflow and start a fresh observation on the next explicit read.

Keep connector continuation separate. Defer it for PostgreSQL, MySQL and
MongoDB. A SQL file export serves a file sink, and an ordinary MongoDB
cursor can still see changes. Snowflake remains unqualified for this
decision. Test ordered queries and exports on an authorized account with
concurrent changes, quota failures and cancellation before relying on
provider result partitions.

Revisit continuation only for a row consumer that needs a larger snapshot.
Require a unique order and one read view across all pages. Bound rows and
bytes per page and in total, page count, elapsed time and handle lifetime.
Close the handle on cancellation or expiry. Retry a failed page only if
the same snapshot and last confirmed boundary survive. Otherwise discard
the incomplete result and restart.

## What proves an attempt produced these rows?

A timestamp, equal totals, batch key or latest success proves no such link.
Live reads show observation time only. Run status, logs, counts, digests and
lineage can establish execution facts but cannot reconstruct overwritten
rows. Keep business rows out of diagnostics and Git. Only expose attribution
through a verified immutable capture and independent evidence checks.

Capture defaults off. Keep the Applications page read-only.
Pipeline writes occur under their own execution authority.
First support a PostgreSQL reporting sink with explicit
keyed writes and a durable receipt in the same destination transaction.
Declare required output keys, projected columns and types, nullability,
unique row keys, grain, units and caps per result set. Reject unsupported
writers, ambiguous keys and undeclared columns in the projection. Bound
the whole set to 500 rows and 512 KiB, or lower declared limits, so two
sets fit the default read input budget. Check actual combined limits too.
Prepare final rows before dispatch. For aggregated writes, prepare the
grouped projection first. A three-line input is insufficient evidence of
a single committed total. Reject writers that cannot verify this mapping.

1. Stage the exact projected write payload privately and durably before
   dispatch. Require deterministic writes with matching returned keys and
   values. Key each receipt by organization, project, environment, pipeline,
   exact attempt, set and output key. Bind payload digest, count, schema
   digest, pipeline version, compiled operation IDs and each resolved
   operation digest separately. Store the source and binding identities
   needed for future authorization. Verify returned rows before commit.
2. Commit each output and its unique receipt together. Serialize retries on
   that key. Bind recovery to the [original effect identity](PIPELINE_SINK_RECOVERY.md)
   as well as recording the recovering attempt. Never claim a prior effect
   as a fresh write. Identical confirmed writes reuse the receipt. Conflicts fail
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
   A required SQL sink skipped on empty input records `no_op`. With no
   write receipt, publish no readable set or synthetic zero. Show authorized
   attempt status as successful with no output if the run succeeded.
   A rejected empty input or failed read remains a failure.
4. Set the lifetime at capture under an installation ceiling. Default to
   seven days. Require a longer policy for monthly comparisons. Display
   expiry before selection. Allow earlier explicit deletion by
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
For this application prepare an approved summary field `unmatched_gross`
before capture. Sum `reported_gross` for captures with `unmatched = 1`
in the selected batch and currency. A totals-only viewer receives the
amount without the lines. Keep the €25 unmatched capture separate from
the €5 refund discrepancy.
Exclude batch-002 even if its event IDs match.

A is baseline. B adds 100 cents to each linked ledger amount, giving
−100 and 400 cents difference. C fails the ledger read. D restores A under
a new attempt. Successful attempts keep net and unmatched gross unchanged.
After D overwrites the destination, B must still show its own rows.
Expected matched difference deltas in cents follow. A dash means failed
input, never zero. Selecting A to B shows two changes of −€1 each.
With no ledger matches, net is still €106.50 and matched difference is
null. Empty input yields no totals row. A failed read yields no result.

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

In a separate fixture split M1's June 1 revenue into €4 coffee and €2 tea.
Keep two transactions. Revenue stays €8.50. Count distinct scheduled
machine-days for coverage (3/4). Counting product rows gives 4/5.
At 33 machines over 31 days even one row per day exceeds the default
1,000-row cap. Reject the whole read or use a reviewed aggregate.
