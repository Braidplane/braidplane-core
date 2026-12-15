# WCAG 2.2 AA release verification matrix

This matrix tracks the 55 Level A and AA success criteria for Braidplane
Community Core’s web interface. The local assessment for
[#160](https://github.com/Braidplane/braidplane-core/issues/160) covers
authentication, project and source setup, pipeline authoring and validation,
deployment, run inspection and recovery, and Proof. See the
[process inventory](../frontend/accessibility/README.md#intended-process-scope)
and [WCAG 2.2](https://www.w3.org/TR/WCAG22/).

## Release evidence

The [candidate assessment](#candidate-and-scope) covers v0.6.0-rc.53.
The last column links each result to observations or outstanding checks.

| Status | Meaning |
| --- | --- |
| Pending | Release evidence is incomplete. |
| Verified | Evidence supports the criterion across its applicable pages and complete processes in the named release scope. |
| Failed | Evidence shows that an applicable page or process fails the criterion. |
| Not applicable | The scoped release has no content or behavior to which the criterion applies. Record why. |

Link each decision to evidence that records the release tag, source revision,
configuration, verification date, pages and complete processes tested, and
browser and assistive technology versions where used. Reopen affected rows
when a change invalidates their evidence. A WCAG 2.2 AA conformance claim
requires verification of every applicable criterion across the claimed scope,
with reasons for each inapplicable criterion. A pass on one workflow check
provides evidence for that state.

### Candidate and scope

On 15 December 2026 we tested a local build of
[v0.6.0-rc.53](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.53)
for [#196](https://github.com/Braidplane/braidplane-core/issues/196).
GitHub resolved the tag to `48c4ccced01c285b7985e8e3f89bf4bab073e1b7`.
The [release workflow](https://github.com/Braidplane/braidplane-core/actions/runs/49621051900/attempts/1)
attested the same revision and version in `record.json`. Its SHA-256 was
`03c408f212a6ccab314aeec3ddb3203cfbaa642d50541f9efa3fbdb6a171697b`.
We verified the record with
`gh attestation verify record.json -R Braidplane/braidplane-core --signer-workflow Braidplane/braidplane-core/.github/workflows/core-release.yml`.
This check covers the signed record. We built from the tagged source with
`task dev` and did not exercise the published container images.

The [assessment setup](../frontend/accessibility/README.md#run-the-automated-assessment)
used macOS 27.2.1, Go 1.26.11, Node 24.19.0, Playwright 1.63.0,
Chromium 153.0.8010.12 and axe-core 4.14.1. We enabled signup and plaintext
connections to the isolated local PostgreSQL fixture. The stack had its own
Mailpit, keys, ports and synthetic Core seed. Server-rendered fixtures supplied
populated states and failures. Provider behavior, external pages and Managed
are outside scope. The [earlier workflow CSV](../frontend/accessibility/matrix.csv)
guided selection. Its separate manual observations apply only to that earlier run.

### Workflow checks

The [complete process inventory](../frontend/accessibility/README.md#intended-process-scope)
defines the target. Each row below lists samples from the candidate and the
listening checks still needed throughout the process, including error paths.

| Process | Browser coverage | Listen for |
| --- | --- | --- |
| Authentication | Signup, email verification, sign-in, MFA expiry and retry, reset, sign-out and simulated Google signup | Input purpose, code errors, time choices and retry focus |
| Setup | Organization and project creation, source picker, repository selection, connection errors and retry | Field help, maturity buttons, branch changes, failures and save feedback |
| Authoring | Builder graph and source edits, contracts, validation navigation, save, proposals and conflicts | Step relationships, diagnostic targets, dialog context and save status |
| Deployment | Bindings, permission changes, deployment review and rollback | Selected target and version, confirmation, refusal and result |
| Runs and recovery | Filter, timeline, dependencies, live updates, delivery evidence and recovery refusal | Status changes, pause, failure reason, recovery outcome and return focus |
| Proof | History, filters, receipt, claims, disclosures and missing evidence | Distinct disclosure names, verdict, historical warning and empty results |

### Regression results

The tagged `task test-accessibility` run passed 161 of 165 executions with no
skips and recorded 850 scans. Two assertions failed at both widths.

- [GitLab setup](../frontend/accessibility/gitlab-connections.spec.cjs)
  expected six organization links. The candidate rendered seven. The revised
  check verifies their names and order before tabbing through each link.
- [Proof claims](../frontend/accessibility/proof-claims.spec.cjs)
  expected the previous supersession message. The revised check requires the
  visible warning that the receipt is historical and no longer current.

Only these test expectations changed. Running
`task test-accessibility -- gitlab-connections.spec.cjs proof-claims.spec.cjs`
against the same application passed all 12 executions and recorded 64 scans.
Replacing matching file, test title and browser project results gives 165
passing executions across two runs. The original and retest report SHA-256
values are `bce754d436584668fe38d5713c03460780d7f32b2fcef0538883569d0cc6289c`
and `34228771b58cdd2c42c5826040efbcf42111860b0fe51383d2959b5bb60cf67b`.
Raw reports stay local.

### Scan results

The combined 866 scans include 388 at 1280 × 720, 44 at 1280 × 900 and 434
at 320 × 900 CSS pixels, with normal and increased text spacing.
No scan reported an axe violation, document overflow beyond the one-pixel
tolerance or definite text contrast failure. Target size passed in all 866.
Bypass, document title, link name and HTML language presence and validity
passed in 842 scans each and were inapplicable in 24 each.

Axe left contrast incomplete in every scan. Supplemental sampling passed
31,627 text samples. Review remains open for 1,175 without rendered HTML
text, 732 without unclipped pixels, 79 spanning the threshold, 16 with
unsupported rendering and four with opacity or related effects.

Axe flagged label matching in 176 scans. The Builder and lineage controls use
+ and − for Zoom in and Zoom out. The [connector help buttons](https://github.com/Braidplane/braidplane-core/blob/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/frontend/views/connector_registration.templ#L123-L129)
use a question mark for maturity details and name the connector. These symbols
represent actions. Check spoken names and voice activation before closing the row.

### Applicability

The candidate frontend templates, scripts and Go sources showed no authored
audio, video, media embeds, playback APIs or media assets in scope. The
`demo.mp4` reference creates dummy bytes for a server test. Both video-caption
and no-autoplay-audio were inapplicable in all 866 scans. There is no live or
recorded media to caption, describe or transcribe and no autoplay to control.
The source review also found no motion or orientation sensor input. Reopen
these decisions if the scoped content or controls change.

### Manual checks

In Brave 156.1.98.63 at 1728 × 969 CSS pixels, a password manager intercepted
initial focus on sign-in. Starting directly on the skip link, Enter focused
`main-content`. Tab reached Email then Password and Shift+Tab returned to
Email. Both inputs had a computed solid 2px outline. Initial Tab order with
the extension and actual zoom were unverified.

VoiceOver 10 was installed and inactive. Desktop capture failed before
activation, so all six listening checks are blocked. No speech was verified.
Repeat the [manual protocol](../frontend/accessibility/README.md#manual-protocol-and-evidence)
with VoiceOver, including landmark and heading navigation, reading order,
keyboard-only traversal, actual 200% text and 400% browser zoom, orientation,
contrast, focus visibility and recovery across complete processes.
The earlier screen-reader deferral for #160 does not apply to #196.
**No WCAG conformance claim follows from these results.**

## Level A and AA criteria

| Criterion | Level | Area | Release status | Evidence |
| --- | --- | --- | --- | --- |
| `1.1.1` | A | Text alternatives | Pending | [Graph and timeline alternatives need review](#workflow-checks) |
| `1.2.1` | A | Time-based media | Not applicable | [No standalone audio or video](#applicability) |
| `1.2.2` | A | Time-based media | Not applicable | [No prerecorded synchronized media for captions](#applicability) |
| `1.2.3` | A | Time-based media | Not applicable | [No prerecorded video needing an alternative](#applicability) |
| `1.2.4` | AA | Time-based media | Not applicable | [No live synchronized media](#applicability) |
| `1.2.5` | AA | Time-based media | Not applicable | [No prerecorded video needing description](#applicability) |
| `1.3.1` | A | Adaptable content | Pending | [Check graph relationships and field associations by ear](#workflow-checks) |
| `1.3.2` | A | Adaptable content | Pending | [Reading order untested with VoiceOver](#manual-checks) |
| `1.3.3` | A | Adaptable content | Pending | [Check instructions for reliance on position or shape](#workflow-checks) |
| `1.3.4` | AA | Adaptable content | Pending | [Both aspect ratios sampled, rotation still open](#manual-checks) |
| `1.3.5` | AA | Adaptable content | Pending | [Check remaining input purposes beyond sign-in](#workflow-checks) |
| `1.4.1` | A | Distinguishable content | Pending | [Review color cues beyond run and Proof verdicts](#workflow-checks) |
| `1.4.2` | A | Distinguishable content | Not applicable | [No automatic audio](#applicability) |
| `1.4.3` | AA | Distinguishable content | Pending | [Resolve 2,006 text samples](#scan-results) |
| `1.4.4` | AA | Distinguishable content | Pending | [Repeat with 200% text](#manual-checks) |
| `1.4.5` | AA | Distinguishable content | Pending | [Inspect images for embedded text](#manual-checks) |
| `1.4.10` | AA | Distinguishable content | Pending | [Check internal clipping at actual 400% zoom](#scan-results) |
| `1.4.11` | AA | Distinguishable content | Pending | [Measure graph edges, boundaries and selected states](#manual-checks) |
| `1.4.12` | AA | Distinguishable content | Pending | [Check control usability with wider spacing](#scan-results) |
| `1.4.13` | AA | Distinguishable content | Pending | [Check hover persistence and dismissal beyond Builder](#workflow-checks) |
| `2.1.1` | A | Keyboard access | Pending | [Keyboard paths sampled across six processes](#workflow-checks) |
| `2.1.2` | A | Keyboard access | Pending | [Review trapping beyond tested dialogs](#workflow-checks) |
| `2.1.4` | A | Keyboard access | Pending | [Review shortcut scope outside graph controls](#workflow-checks) |
| `2.2.1` | A | Timing | Pending | [Check remaining time limits beyond MFA and callback](#workflow-checks) |
| `2.2.2` | A | Timing | Pending | [Run pause sampled, review other updates](#workflow-checks) |
| `2.3.1` | A | Flashing | Pending | [Check flashing during transitions and live changes](#manual-checks) |
| `2.4.1` | A | Navigation and focus | Pending | [Sign-in skip target reached after direct focus](#manual-checks) |
| `2.4.2` | A | Navigation and focus | Pending | [Review title quality beyond rule checks](#scan-results) |
| `2.4.3` | A | Navigation and focus | Pending | [Email and password order sampled](#manual-checks) |
| `2.4.4` | A | Navigation and focus | Pending | [Review link purpose in context](#scan-results) |
| `2.4.5` | AA | Navigation and focus | Pending | [Check alternative routes to independent pages](#workflow-checks) |
| `2.4.6` | AA | Navigation and focus | Pending | [Review headings and repeated disclosure labels](#workflow-checks) |
| `2.4.7` | AA | Navigation and focus | Pending | [Verify rendered focus beyond computed outlines](#manual-checks) |
| `2.4.11` | AA | Navigation and focus | Pending | [Check overlays and compact dialogs for obstruction](#manual-checks) |
| `2.5.1` | A | Input methods | Pending | [Check alternatives for all graph gestures](#workflow-checks) |
| `2.5.2` | A | Input methods | Pending | [Builder cancellation sampled](#workflow-checks) |
| `2.5.3` | A | Input methods | Pending | [Review symbolic buttons and spoken operation](#scan-results) |
| `2.5.4` | A | Input methods | Not applicable | [No device-motion controls](#applicability) |
| `2.5.7` | AA | Input methods | Pending | [Keyboard graph edits sampled, review pointer alternatives](#workflow-checks) |
| `2.5.8` | AA | Input methods | Pending | [Target size rule passed in sampled states](#scan-results) |
| `3.1.1` | A | Language | Pending | [Language attributes sampled, review remaining pages](#scan-results) |
| `3.1.2` | AA | Language | Pending | [Check language changes in mixed content](#manual-checks) |
| `3.2.1` | A | Predictable behavior | Pending | [Review context changes on focus](#workflow-checks) |
| `3.2.2` | A | Predictable behavior | Pending | [Repository selection sampled, check other input changes](#workflow-checks) |
| `3.2.3` | AA | Predictable behavior | Pending | [Organization link order retested, compare across pages](#regression-results) |
| `3.2.4` | AA | Predictable behavior | Pending | [Compare repeated controls across workflows](#workflow-checks) |
| `3.2.6` | A | Predictable behavior | Pending | [Inspect help placement across page sets](#manual-checks) |
| `3.3.1` | A | Input assistance | Pending | [Check announcements of validation errors](#workflow-checks) |
| `3.3.2` | A | Input assistance | Pending | [Check field instructions and required indicators](#workflow-checks) |
| `3.3.3` | AA | Input assistance | Pending | [Check corrective guidance beyond sampled retries](#workflow-checks) |
| `3.3.4` | AA | Input assistance | Pending | [Review safeguards beyond rollback and recovery](#workflow-checks) |
| `3.3.7` | A | Input assistance | Pending | [Check repeated entry across complete processes](#workflow-checks) |
| `3.3.8` | AA | Input assistance | Pending | [MFA and reset sampled, review remaining sign-in paths](#workflow-checks) |
| `4.1.2` | A | Assistive technology compatibility | Pending | [Verify names, roles and state changes in VoiceOver](#manual-checks) |
| `4.1.3` | AA | Assistive technology compatibility | Pending | [Listen for status updates in all six processes](#workflow-checks) |
