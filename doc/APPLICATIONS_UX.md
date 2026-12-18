# Applications editor and viewer

Design handoff for [#1020](https://github.com/Braidplane/braidplane-core/issues/1020)
under [#782](https://github.com/Braidplane/braidplane-core/issues/782).
The screenshots show the initial design direction for a single-page,
read-only application. The prototype uses synthetic data and simulates
reads, permissions and Git actions. Its navigation across roles and its
scenario switches are review aids. Core must use the signed-in member’s
actual permissions. These screens illustrate proposed behavior.

![Settlement Review canvas with Matched difference selected between the component library and its field and layout controls.](images/applications/canvas.png)

## Where the editor belongs

Give **Applications** its own entry in the project. Offer **New application**
even before selection. Show the active revision in the quick look. Open
**View** on the published page and **Edit definition** in a dedicated editor.
Keep the [authenticated shell](DESIGN_SYSTEM.md#shell-and-navigation),
target switcher and a return link to Applications. Authors can find a page
without knowing which pipeline produced its data. A live sales report
may have no pipeline at all.

We compared two prototype paths for adding a net metric beside a batch
filter and checking it against the events table.

- The standalone builder keeps the component list, page and selected
  field visible together. The hands-on version lets an author drop a
  source onto the metric, resize it and undo the move. Leaving the catalog
  makes the target harder to check. Retain the shell context during editing.
- The Pipeline Builder-style workspace keeps navigation and target in view.
  Split mode helps an experienced author check the field against source.
  With both side panels open, the source pane takes space from the events
  table. Switching back also asks which edits to keep when source and
  canvas disagree.

Use the standalone layout with collapsible panels. Reuse Pipeline Builder
selection, typed field mapping, exact contract inspection, diagnostics,
draft comparison and conflict handling. Call the editing surface **Canvas**.
Keep file editing in Git and the CLI. Offer no code editor, JavaScript
or arbitrary expressions.

## Author walkthrough

### Arrange the page · [#1008](https://github.com/Braidplane/braidplane-core/issues/1008)

Start from a template or open a definition at an exact Git commit.
Label the working copy **Unsaved draft** after the first change. Keep it
in the session. Open unsupported content read-only and explain why save
is blocked.

On the 12-column canvas, put Batch above three metrics, then add the
events table below them. Select a block to change its label, position,
size or binding in **Properties**. Show labeled synthetic samples or
placeholders before preview. Preserve component IDs and bindings through
moves, removal of neighbors, undo and redo. Warn before discarding edits.

Keep focus visible. Tab through the library, page outline and properties.
Enter or Space adds or selects. On a focused block, arrows move and Shift plus arrows resize.
Escape cancels a drag. Provide labeled row, column, width and height inputs,
Remove, Undo and Redo buttons. Keep shortcuts out of text inputs. Announce
collisions and retain the last valid position. After removal focus the next
block or Add component.

On compact screens collapse **Outline and bindings** below the component
library. Stack the page above the selected properties. Keep focus on the
chosen block and preserve saved coordinates when the layout stacks.
Keep horizontal scrolling inside the table.

### Check the data · [#1009](https://github.com/Braidplane/braidplane-core/issues/1009)

Bind components to named datasets. For sales, choose an approved saved
PostgreSQL query on a bound data source. In **Vending sales**, inspect
`daily_sales` on North PostgreSQL. Map `revenue_cents` to Revenue or
`sales_count` to Transactions. No pipeline is required. Check live read
access separately from permission to see the page.

For Settlement Review, choose separately authorized captured results and
label the attempt selectors **From** and **To**. Inspect the exact dataset
revision, row grain, keys, types, units and null policy before mapping
filter inputs, metric fields, table columns and chart categories.

Follow the references in **Properties** by keyboard or pointer.

- Inspect `event_lines.difference`. **Used by** opens Matched difference.
- On the metric, **Uses** opens `batch_totals.matched_difference`.
  Show how the approved summary aggregates linked lines. **On selection**
  points to Settlement events by `line_id` when the viewer has detail access.
- Show a **Synthetic sample** badge beside example values. An author
  with field metadata and Git proposal rights can map fields, validate
  and propose changes without seeing business rows. If live preview is denied, say so and
  preserve the draft. Never pass samples off as a read.

**Validate** uses the CLI's server checks without fetching rows. Link each
error to its field and focus the first one. For example, “Net settlement
needs a numeric field” takes the author to the Metric's field picker.
Keep edits if a binding disappears or access expires. Omit inaccessible choices.

**Preview** runs the validated draft as the author in the viewer below.
Mark it **Draft preview**. Discard late responses after edits or target
changes. Return to the selected block on close. Editing and validation
alone must issue no business reads.

### Review and release · [#1010](https://github.com/Braidplane/braidplane-core/issues/1010)

1. **Save to Git** shows the repository, branch, base commit and one
   application directory. List the manifest and highlight affected paths
   beside the normalized diff. For Settlement Review, show `application.yaml`
   referencing `datasets.yaml`, `metrics.yaml` and `pages/overview.yaml`.
   Editing the metric and moving its tile changes the last two files.
   Show each field's owning file. Keep inline sections inline and preserve
   source formats and untouched bytes. Confirm one [atomic proposal](https://github.com/Braidplane/braidplane-core/issues/1026)
   for all changes. Exclude credentials, preview rows and editor state.
   Retain the draft on rejection. If the base changed, compare authorized
   files and offer **Reapply** against the new commit. For example, keep a
   teammate’s new page description while reapplying a layout change.
   Recheck path access on a move. A verified move preserves the link,
   grants and history. A recreated slug inherits no grants.
2. Link to repository review. Reopen the saved commit in the editor and CLI
   and check that an unchanged round trip produces the same definition.
   Keep the active page available through review and merge.
3. **Validate and publish** names the environment, current revision and exact reviewed,
   merged commit. Require separate confirmation and fresh validation.
   Block unmerged changes. If another publication wins, show the new
   active revision and require a fresh selection.
4. **Roll back** shows the active and prior publication side by side.
   Confirm the target and repeat publication checks. Show the new active
   generation on success. A failed check leaves the current page intact.
   Explain that rollback restores the page definition. Live sales can
   still change and captured results can expire.

![Git review for a label change. Only pages/overview.yaml changes and revision 4 stays active.](images/applications/git.png)

## Find a report · [#1027](https://github.com/Braidplane/braidplane-core/issues/1027)

A finance member with only application access opens **My applications**
from the sidebar or compact menu. Filter before search, counts and paging.
The example shows a member who can open both reports. With access only
to Settlement Review, show just that report and its permitted context,
even when project and environment lists are unavailable. Show “No applications available”
when none qualify. The list and stable link open the same authorized
publication without reading rows. Never switch environments on denial.
Keep that link through a verified move or rollback.

![My applications lists Settlement Review and Vending sales for a member with access to both.](images/applications/reports.png)

## Published view · [#789](https://github.com/Braidplane/braidplane-core/issues/789)

Show permitted project and environment context and the publication
revision. Keep author controls out of the viewer. Publishing grants no
data access. Recheck [each permission](https://github.com/Braidplane/braidplane-core/issues/1025)
on use.

| Permission | What it adds |
| --- | --- |
| Summary | Approved totals only. Send no hidden transaction rows. |
| Detail | Enable contributing rows and row expansion within the approved scope. |
| Minimal attempt status | Show a failed attempt without diagnostics or a result ID. Otherwise omit it. |
| CSV | Offer **Export applied table** for authorized data. Losing export leaves permitted reads intact. |
| Evidence | Show only independently permitted links. Finance can inspect approved lines without run history, SQL or Git. |

Show filters, totals, category bars and expandable rows in that order. Use escaped Text for scope, Filter for
selection, Metric for totals, a labeled bar Chart with a table alternative,
and Table for detail on both pages. Give row disclosures keyboard buttons
with an expanded state. Announce read status without moving focus.

| State | What the viewer sees |
| --- | --- |
| Before load or after a filter change | Show **Apply** and mark pending inputs. Keep any previous result labeled with its applied inputs and observation time with timezone. |
| Loading | Apply or **Refresh** clears old values. Show progress and ignore superseded replies. |
| Ready | Show applied inputs, observation time and signed amounts. Offer bounded CSV only for a complete authorized result. Require refresh if the export check detects a change. |
| Empty or zero | “No matching rows” describes an empty selection. Render a reported zero as €0.00. |
| Missing or partial | Label missing values and show coverage beside totals. Never infer zero from an absent report. |
| Stale or missing evidence | Label the older observation or show “Evidence unavailable”. Keep independently valid rows separate from run claims. Omit unauthorized links. An expired required capture blocks comparison. |
| Access denied | Clear results, links and export. Show “Access denied” without naming hidden resources. |
| Failed read | Clear values. Offer Retry for a timeout or source failure, narrower filters for overflow, and an author review for a changed binding. Never total a truncated result. |

### Explain an applied total

Swapping **From** and **To** marks changes pending. Keep the applied pair
and its totals visible until **Apply**. On a selectable metric or chart
category, Enter or Space narrows the already authorized table to
contributors. Label the subset and disable CSV. Keep totals fixed. On
compact screens place **Clear selection** before the table. Clear restores
all applied rows and returns focus to the initiating control. A new
observation clears selection. Require an explicit action for any extra read.

### Two checks for the same renderer

#### [Settlement Review](https://github.com/Braidplane/braidplane-core/issues/792)

Apply [batch-001](../scripts/installation/settlement/expected.json).
Expect €106.50 net and €3.50 fees. Chart two captures and one refund.
Expand the refund to see −€15 reported against −€20 in the ledger,
a +€5 difference. The €25 capture lacks a ledger entry. Show its
difference as missing. With [comparison controls](https://github.com/Braidplane/braidplane-core/issues/1006),
choose baseline A then B with each linked ledger amount €1 higher.
Matched difference falls from €5 to €3. Select the −€2 change.
The matched capture moves from €0 to −€1 and the refund from +€5
to +€4. Each contributes −€1. Clear and select unmatched gross to
isolate the €25 capture. Swap attempts and apply to see +€2. An added or
removed row has a missing side and no row delta.
With all ledger matches absent, keep €106.50 net and show matched
difference as unavailable. Empty input shows no events. A failed
ledger read shows an error and no delta.

![Selecting the −€2 change narrows the events table to a capture and a refund, each contributing −€1.](images/applications/comparison.png)

#### [Vending sales](https://github.com/Braidplane/braidplane-core/issues/793)

Apply North for June 1–2, 2026 UTC. On June 1 M1
reports two coffees totaling €6 and M2 one tea at €2.50. Chart revenue
by product. The June 2 table shows M1's explicit €0.00 and M2's
“No report”. Show €8.50, three sales and 3/4 machine-days reported.
In a second sample split M1's June 1 sales into €4 coffee and €2 tea.
Select Tea to see two rows. Revenue stays €8.50 and coverage stays
3/4 because each scheduled machine-day counts once. Clear the selection.
Apply M2 alone on June 2 for missing totals and 0/1 coverage.
After a late €1 tea report, refresh for €1 and 1/1. Apply both days
and machines again for €9.50 and 4/4 coverage.

![North has reports for three of four machine-days. On June 2 M1 reports €0.00 and M2 has no report.](images/applications/vending.png)

## Continue from an MCP client

The reviewed prototype places the MCP client beside signed-in Core and
stacks them on compact screens. Compare **Client received** with the
browser after each action. The side-by-side display and scenario picker
are review aids. In Core, show the signed-in member, destination and
next action. Move focus to the destination heading when the link opens.

### Compare and share · [#1029](https://github.com/Braidplane/braidplane-core/issues/1029)

1. **Open comparison** takes Mia to Settlement Review in Payments / dev,
   revision 4. Check access to batch-001 and both attempts A → B.
   Show **No data loaded** until **Apply**. The client still has no values
   after Mia reads the report in Core.
2. **Share totals** names the client, applied observation and requested
   fields. **Cancel** sends nothing. **Share once** sends €5 for A, €3
   for B and the −€2 change with observation time. For summary-only
   access, omit transaction rows from both text and structured results.
3. **Share detail** needs its own permission and consent. Show the two
   linked event IDs and their −€1 contributions in the client. Keep
   evidence links and CSV separate. If the projection exceeds the limit,
   return `MCP_RESULT_TOO_LARGE` without partial values. Offer totals,
   narrower filters or the exact browser view.
4. Repeat with **Open report** for North on June 1–2. Apply the saved
   read without a pipeline. Sharing totals gives €8.50, three sales and
   3/4 coverage. Only permitted detail identifies M1’s zero and M2’s
   missing report on June 2.

![Mia shared the €5 and €3 totals and the −€2 change. Only her Core browser shows the two contributing rows.](images/applications/disclosure.png)

**Export applied table** requires CSV permission independently of disclosure.
Return a receipt and a first-party download path to the client. Show the
member, applied filters, ordered pair if applicable, generation, columns
and row count in Core. At **Download**, recheck the session, permission
and exact result. Keep file bytes and credentials out of chat. If the
receipt expires or the result changes, require **Refresh** and a new export.
Denial of CSV alone leaves authorized reads intact.

### Continue a proposal · [#1030](https://github.com/Braidplane/braidplane-core/issues/1030)

**Continue proposal** opens the four-file comparison at the expected Git
base. Show the draft identity, unchanged manifest and datasets, metric
formatting and page edits. Flag binding or compatibility changes.
**Open canvas** resumes the same definition. **Review changes** returns to the
diff. Block an incomplete bundle before editing or submission.

![The author reviews metric formatting and page edits in one proposal. The manifest and datasets remain unchanged.](images/applications/proposal.png)

If the base changed, **Reapply** keeps the newer page description and
reapplies the layout edits for review. A metadata-only author with proposal
rights can validate and submit without reading rows or publishing.
For an authorized preview, name the exact draft and fields before asking
to share net and fees once. Any edit requires a new decision.

**Submit proposal** sends one atomic change. Return the proposal ID and
review status. Leave review and merge with the Git provider. If the grant
is revoked while queued, stop before the push.

### Confirm a protected action

Show the initiating client, signed-in actor, original grant, request ID,
scope, exact change and expiry. Offer **Decline** before **Confirm once**.
Core rechecks authority and consumes each confirmation once. Return only
safe status to the client.

- **Review publication** shows the reviewed, merged commit and target.
  For example, publish `71cd03` to Payments / dev from generation 4 to 5.
  If generation 4 is no longer active, require a fresh review.
- **Review assignment** brings the same administrator to Mia’s prepared
  role for Settlement Review in dev. List the effective access before
  **Assign role**. Summary access excludes rows, exports, evidence and
  authoring. If the role now includes detail, invalidate the request.
  Grants stay outside Git.

![Ava reviews Mia’s proposed summary access in dev. The client still awaits a decision.](images/applications/assignment.png)

### Resume safely

Follow [#263](https://github.com/Braidplane/braidplane-core/issues/263)
for **Copy agent context**. Copy only the Core URL and permitted identifiers
for the exact destination, revision and selection. Exclude report values,
credentials and chat history. In a fresh session recheck access and wait
for an explicit read. A link or chat reply grants nothing and approves
no change.

On expiry or a changed target, explain why a new request is needed.
Never substitute another environment or replace an expired capture with
live data. On access loss clear affected data and stop pending work.
After a lost reply, **Check operation status** looks up the original
request before any retry. Reopening a closed request cannot repeat it.
Disabling MCP alone leaves the ordinary browser workflow available.

## Contract and rollout

Follow [#783](https://github.com/Braidplane/braidplane-core/issues/783)
for grants, compatibility, evidence, retention and read limits. Resolve
changes there before implementation. While disabled, hide both entries
and block direct routes, proposals, reads and downloads. Preserve existing
snapshots. [#795](https://github.com/Braidplane/braidplane-core/issues/795)
still needs to decide whether installations can opt out permanently
after rollout and how upgrades preserve explicit disablement.
