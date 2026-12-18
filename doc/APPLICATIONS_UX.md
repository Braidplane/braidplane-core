# Applications editor and viewer

Design handoff for [#1020](https://github.com/Braidplane/braidplane-core/issues/1020)
under [#782](https://github.com/Braidplane/braidplane-core/issues/782).
These are proposed interactions for one read-only page. The examples use
synthetic data. No editor or viewer ships with this document.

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

Use the standalone layout with collapsible panels. Reserve **Preview** for
an explicit read. Call the editing surface **Canvas**. Show source changes
in the Git diff and keep the CLI path for authors who edit files directly.
Defer a second editable source pane.

## Author walkthrough

### Arrange the page · [#1008](https://github.com/Braidplane/braidplane-core/issues/1008)

Start from a template or open a definition at an exact Git commit.
Label the working copy **Unsaved draft** after the first change. Keep it
in the session. Open unsupported content read-only and explain why save
is blocked.

Add a Filter above the Metric and Table on the bounded grid. Select a component to change
its label, position, size or binding in **Properties**. Show placeholders
until preview. Preserve component IDs and unaffected bindings through
moves, removal of neighbors, undo and redo. Warn before discarding edits.

Keep focus visible. Tab through the library, page outline and properties. Enter or Space adds
or selects. On a focused block, arrows move and Shift plus arrows resize.
Escape cancels a drag. Provide labeled row, column, width and height inputs,
Remove, Undo and Redo buttons. Keep shortcuts out of text inputs. Announce
collisions and retain the last valid position. After removal focus the next
block or Add component.

On compact screens use the shell menu and stack the outline, selected
properties and page in document order. Keep the selection visible when
panels close. Stack components for reading without changing saved coordinates.
Keep horizontal scrolling inside the table.

### Check the data · [#1009](https://github.com/Braidplane/braidplane-core/issues/1009)

Choose an authorized captured result for Settlement Review or a saved
query for sales. Map typed filter inputs, metric field and currency,
visible columns and chart category. Use the same picker for drag and
keyboard selection. For comparison, label the two attempts **From** and **To**.

**Validate** uses the CLI's server checks without fetching rows. Link each
error to its field and focus the first one. For example, “Net settlement
needs a numeric field” takes the author to the Metric's field picker.
Keep edits if a binding disappears or access expires. Omit inaccessible choices.

**Preview** runs the validated draft as the author in the viewer below.
Mark it **Draft preview**. Discard late responses after edits or target
changes. Return to the selected block on close. Editing and validation
alone must issue no business reads.

### Review and release · [#1010](https://github.com/Braidplane/braidplane-core/issues/1010)

1. **Save to Git** shows the repository, branch, path, base commit and
   normalized definition diff. Confirm to propose only the definition.
   Keep preview rows, credentials and editor state out of Git. On rejection
   or a stale base, preserve edits and offer comparison with the new base
   before reapplying changes or discarding them.
2. Link to repository review. Reopen the saved commit in the editor and CLI
   and check that an unchanged round trip produces the same definition.
   Keep the active page available through review and merge.
3. **Publish** names the environment, current revision and exact reviewed,
   merged commit. Require separate confirmation and fresh validation.
   Block unmerged changes. If another publication wins, show the new
   active revision and require a fresh selection.
4. **Roll back** shows the active and prior publication side by side.
   Confirm the target and repeat publication checks. Show the new active
   generation on success. A failed check leaves the current page intact.
   Explain that rollback restores the page definition. Live sales can
   still change and captured results can expire.

## Published view · [#789](https://github.com/Braidplane/braidplane-core/issues/789)

Open signed-in links with project and environment visible in the shell.
Show the publication revision above the filters. Publishing grants no data access. Recheck access on every read. Keep author controls out
of the viewer. When Applications is disabled, expose neither navigation
nor direct routes.

Keep the Settlement Review prototype's sequence of filter, totals, review
queue and expandable row detail. Use escaped Text for scope, Filter for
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

### Two checks for the same renderer

- **[Settlement Review](https://github.com/Braidplane/braidplane-core/issues/792)**.
  Apply [batch-001](../scripts/installation/settlement/expected.json).
  Expect €106.50 net and €3.50 fees. Chart two captures and one refund.
  Expand the refund to see −€15 reported against −€20 in the ledger,
  a +€5 difference. The €25 capture lacks a ledger entry. Show its
  difference as missing. With [comparison controls](https://github.com/Braidplane/braidplane-core/issues/1006),
  choose baseline A then B with each linked ledger amount €1 higher.
  Matched difference falls from €5 to €3. Swapping attempts changes
  the delta from −€2 to +€2. A failed attempt yields no delta.
- **[Vending sales](https://github.com/Braidplane/braidplane-core/issues/793)**. Apply North for June 1–2, 2026 UTC. On June 1 M1
  reports two coffees totaling €6 and M2 one tea at €2.50. Chart revenue
  by product. The June 2 table shows M1's explicit €0.00 and M2's
  “No report”. Show €8.50, three sales and 3/4 machine-days reported.
  Selecting only M2 on June 2 gives missing totals and 0/1 coverage.
  After a late €1 tea report, refresh the full period to see €9.50
  and 4/4 coverage.

## Decisions still with the contract

Before implementation, reconcile both walkthroughs with
[#783](https://github.com/Braidplane/braidplane-core/issues/783).
Its contract decides the grants for each control, which bindings survive
revision changes, when evidence proves an exact attempt and which limits
or retention rules block a read. The prototype's simulated saves, fixed
batch and sample queries cannot settle those questions. Test both pages
with current and revoked access, including direct requests and keyboard-only
use at compact width.
