# Pipeline proposal authority

Pipeline publication requires both current Braidplane permission for the
initiating member and authority for the exact Git repository operation. Neither
membership, email equality nor possession of a queued job establishes provider
authority. Provider branch rules remain authoritative.

## Explicit identity modes

Select one allowed mode and one bound principal for each attempt:

| Mode | Bound authority |
|---|---|
| Delegated user | Authenticated provider user grant, restricted by user and application permissions |
| Organization service | Explicitly enabled repository-scoped app installation or bot |
| Repository credential | Active writable plain Git data source and its configured static credential |

Never fall back to another principal, credential or mode after denial, expiry,
revocation or an unsupported provider capability. Immutable provider and
repository IDs bind provider-native authority; names, URLs, commit authors and
email remain display metadata. Email equality cannot authenticate, link or
recover an account, select credentials or grant access.

Plain Git authority binds organization, project, data source, credential,
credential revision, sanitized destination, tracked base ref and non-secret
configuration hash. It claims no GitHub/GitLab account, installation or PR/MR.
Its executor writes only a separate proposal branch using non-force pushes;
it never writes the tracked branch. Success records the exact branch and commit
with no provider review identity, URL or lifecycle state.

## Queue and revocation

The synchronous path records the initiating member, repository, selected mode
and principal. Queue payloads carry opaque references, not provider tokens,
sessions, email or general-purpose member credentials.

A delegated Core request also binds the River job to the initiating OAuth
grant, an access credential hash, the stable tenant and resource identities,
the operation scope revision, and a digest of the saved job arguments. Admission
stores this binding in the enqueue transaction. Each worker attempt and result
write rechecks the binding and current authorization. Authorizing a new OAuth
credential does not extend an existing job's lifetime. Dedicated delegated
queues keep older workers from claiming these jobs during an upgrade. Apply
the migration and start consumers for the new queues before admitting work.

Before each provider mutation, reload and revalidate the member's current
permission, organization policy, repository binding, selected principal and
active credential/installation. Retries repeat those checks with the same
identity mode. Membership loss, grant revocation, repository deselection,
rebinding, credential revision changes and incompatible policy changes fail the
attempt closed. The proposal service and executor own this queued authorization
exception; HTTP endpoints still authorize through `authorization.Service.Can`.

Creating a pipeline checks `pipelines:create` against the owning project.
Publishing an existing pipeline checks `pipelines:update` against its logical
pipeline identity. The control worker verifies the queued member and attempt.
Its encrypted execution request binds the membership, project, pipeline or
creation, attempt and current provider authority in the dispatch transaction.
The isolated executor presents its live request ID and claim token before
opening the repository, pushing a branch and creating or updating a PR/MR.
Each check resolves current bindings for that exact operation and applies OPA.
A revocation after the push can leave a proposal branch with no review object.

For delegated GitHub draft publication, the saved request pins the installation,
repository, connection configuration and provider credential revision. The
control worker rechecks the original grant before token mint and release. The
isolated executor uses the original River request and its current claim to
reauthorize GitHub calls, including the proposal lookup and subsequent write.
If the write cannot be confirmed, the attempt stops and asks the operator to
inspect the branch and pull request before retrying.

Delegated GitHub creation binds the original grant and saved creation request
to the executor claim at project scope. It uses the same repository and
credential checks as delegated GitHub draft publication. Core rejects an
overwrite of an existing definition. An explicit retry keeps the original
creation and branch and assigns a new attempt with the current credential
revision. Apply migration 23 before admitting jobs on the new delegated
creation queue.

Delegated plain Git drafts and creations check their original grant before
releasing the saved static credential and before Git preflight, each clone
and push. If Core cannot confirm a push, it asks the operator to inspect
the proposal branch before retrying. Apply migration 23 before admitting
jobs on the delegated plain Git queue.

GitLab draft and creation publication use the managed organization connection
with both `api` and `write_repository`. Save the project repository settings
to bind that connection to the exact GitLab project. The control worker
reauthorizes against the original delegated job before renewal and can accept
the new revision of the same credential. The isolated executor rechecks that
revision and the current grant before Git and merge-request requests. If a
merge-request write is rejected or cannot be confirmed after a push, inspect
the proposal branch and merge request. An explicit retry uses the same branch
and checks for an existing merge request before creating one. Apply migration
23 and update both workers before using the GitLab publication queue.

A delegated draft refresh pins the existing PR or MR and the selected
repository configuration and credential revision. It uses a GitHub App
pull-request read token or the saved GitLab credential. Core checks live
authority before GitLab renewal and each provider request. A confirmed renewal
updates the pinned credential revision for this attempt. Core verifies the
provider result against the saved proposal before updating the draft. A partial
read leaves the previous proposal state and ends the attempt. Apply migration
23 and the executor grants for the new delegated refresh queue before
admitting more refreshes.

Before adopting this schema, drain old executors and coordinate the runtime
and executor upgrade. Old encrypted proposal requests lack a bound target.
The new executor refuses them. A retained control-queue job can reauthorize
and submit a fresh request using its original proposal attempt.
For delegated GitHub drafts, apply migration 21 and upgrade both worker roles
before admitting new requests. A queued draft from before this change needs a
fresh publication request to capture the provider credential revision.

Provider calls remain confined to the retained proposal branch and its PR/MR
lifecycle. No merge, repository administration, protection bypass, secret
management or unrelated repository operations are authorized. Unsupported
capabilities fail explicitly. Preserve partial remote state for explicit
recovery rather than silently deleting branches or proposals.

Creation proposals cannot overwrite an existing target file. A recorded success
cannot be replaced by a delayed failure. Git review/merge and reconciliation
remain explicit; publishing a proposal alone creates no canonical runtime version.

## Attribution and validation

Distinguish the initiating member from the executing provider principal in safe
audit/UI data. Record the selected mode, bound repository/branch, attempt,
operation, outcome and timestamps without exposing credentials, session values,
raw provider responses or database IDs.

The [lifecycle](../service/pipelinesvc/proposal_lifecycle.go),
[service authorization](../service/pipelinesvc/service.go) and
[executor](../service/pipelinegit/proposal_executor.go) implement this contract.
Test tenant mismatch, immutable binding changes, revocation while queued,
provider denial, retries without fallback, creation conflicts and safe results.
Use hermetic fakes for units and explicitly owned provider fixtures for
integration; tests must not require private source or credentials.

## Separate provider acceptance checks

| Workflow | Acceptance evidence required |
|---|---|
| Delegated GitHub draft publication | Use the draft publish route and a synthetic GitHub repository. Verify the exact installation, token scope and proposal request. Cover revocation before credential release, changed authority before write and an unconfirmed response. |
| Delegated GitHub creation | Use the creation route and a synthetic Git remote and GitHub API. Cover no-overwrite behavior, revocation and changed saved requests, an unconfirmed pull-request write, and recovery of the original branch. |
| Delegated plain Git branch publication | Exercise draft and creation routes with a synthetic Git remote. Cover credential rotation, revocation before clone fallback and push, and a committed branch with a lost acknowledgement. |
| Delegated GitLab publication | Exercise draft and creation with the exact repository and renewed credential. Cover denial before a push or merge-request write, an unconfirmed write after a confirmed push, and retry against the same branch. |
| Delegated GitHub and GitLab draft refresh | Verify the exact PR or MR, credential mint or renewal, revocation before a follow-up read, and preservation of the prior state after an incomplete response. |
| Data source schema refresh | Verify the provider calls used for schema discovery, including credential renewal, pagination and revocation during discovery. Check partial or uncertain results before writing the cache. |
| Saved-query execution | Verify the saved query, data source, parameter and credential scope at dispatch and follow-up calls. Test expiry or revocation and distinguish an unconfirmed outcome from a confirmed refusal. |
| Other provider effects | Record the destination, credential revision, operation and outcome for each effect. Cover revocation at its provider boundary and the recovery path if the effect cannot be confirmed. |

## Application proposal execution

The [Applications executor](../service/pipelinegit/application_proposal.go)
accepts a validated source map from one application directory. This is an
internal integration point. It adds no editor, queue consumer or MCP route.

1. Validate the entire definition and resolve file ownership before admission.
   Include the manifest and every required input, even unchanged files.
   Supply the original SHA-256 for each existing file. An empty digest
   requires a new path. Supply bytes only for creates and edits. The executor
   accepts up to 64 YAML or JSON files, 1 MiB per edit and 4 MiB of edits
   in total. It supports neither deletion nor moves.
2. Use `ReviewFiles` to show the full comparison. Bind the confirmed bytes
   and destination to one job and one unique branch under
   `braidplane/applications/`. Save the operation digest separately from
   the payload. Keep the job ID and admission time stable across retries.
3. Implement `ApplicationProposalGuard` against the live claim. Verify the
   member, tenant, project, repository, principal and application policy.
   Authorize every path against the validated source map. For delegated jobs,
   check the initiating grant and original access credential hash. Only
   member jobs without delegation leave both fields empty.
4. Call `ResolveApplicationProposalAuth` on the control worker and
   `ExecuteResolvedApplicationProposal` on the isolated executor. Protect
   the request with the existing encrypted boundary. Recheck the claim
   when saving or disclosing the result. Return only the branch and commit
   for plain Git. Native review also returns the provider, review ID and state.

The executor stages raw blobs against the pinned base and pushes one commit.
A create-only Git lease rejects even a fast-forward if another writer creates
the proposal branch first. A retry rebuilds the same commit and checks both remote heads. A different
head requires a new comparison. Git cannot lock the tracked branch during
a proposal push. If it advances during the push, the branch may remain,
and the executor withholds success.

GitHub and GitLab accept branch names when creating reviews. Only enable
creation when the repository can keep both refs at the verified commits
through the provider operation. Supply that guarantee through
`ApplicationReviewProtection`. A local worker lock leaves other writers
free to change the branches. Without protection, the executor can recover
an existing review but stops before opening a new one. The pushed branch
remains available for inspection.

Before creating a PR or MR, persist a single reservation per proposal across
all attempts. After a lost response, retry with the same job. The executor
looks up the exact open review by repository, branches and commit.
If a reservation exists but the review is missing, inspect the provider
before starting another proposal. Never reset a reservation automatically.

Application jobs pin the provider credential revision through recovery.
Rotation or GitLab OAuth renewal stops the attempt, even under the same grant.
Inspect the branch and any existing review before authorizing a fresh job.
