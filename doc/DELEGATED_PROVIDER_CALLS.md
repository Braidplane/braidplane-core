# Delegated provider calls

This record covers [Core #308](https://github.com/Braidplane/braidplane-core/issues/308).
Use it to select provider acceptance cases for
[#326](https://github.com/Braidplane/braidplane-core/issues/326). The tests use
disposable PostgreSQL, synthetic credentials and fixtures owned by the test.
Repeat the applicable checks against the same installed release candidate used
for the rest of #326. Record the candidate version, commit, platform and
configuration with the provider request sequence and the state Core retained
after each case. Use synthetic credential markers and omit token values.

Revocation stops later calls and result publication. A provider can still
finish a request it received before revocation.

## Schema refresh

The queue binds the OAuth grant, access credential and exact import attempt to
the data source's connection configuration and credential revision. HTTP,
PostgreSQL, MySQL, HubSpot, S3, FTP, Generic Git HTTPS and SSH, managed GitHub,
managed GitLab OAuth, selected-file Google Workspace, BigQuery, MongoDB and
public Snowflake refreshes check the binding before credential release,
provider dispatch, follow-up requests and cache publication. An OAuth renewal
can advance the credential and connection revisions together. A changed
credential or configuration requires a new refresh request. Stripe refreshes
use a local catalog.

`TestDelegatedCoreOperations/isolated_schema_provider_authority` exercises the
Core route, River worker and restricted executor. It proves user and machine
dispatch to the configured HTTPS test destination, denial after configuration,
credential or queued request changes, and denial when access expires between
requests. A truncated response leaves the prior cache intact.
`TestDelegatedCoreOperations/queued_schema_refresh` also exercises the
PostgreSQL adapter interface and denial before cache publication.
`TestConnector_SchemaRechecksBeforeColumns` exercises the real PostgreSQL
connector and denies a follow-up catalog query before returning a schema.
`TestDelegatedCoreOperations/isolated_MySQL_provider_authority` exercises the
MySQL queue and scoped executor with a disposable MySQL database. A machine
refresh succeeds. When the user's access credential expires after the table
list, Core refuses the column lookup and preserves the prior cache.
`TestDelegatedCoreOperations/isolated_HubSpot_provider_authority` covers
properties and custom object discovery, same-account renewal, access expiry
between property requests, and a response missing its result list. Expired
access or incomplete discovery leaves the prior schema cache intact.
`TestDelegatedCoreOperations/isolated_S3_provider_authority` covers a machine
refresh across two object-list pages and two sample reads. It also covers
revocation before the next page or the first sample, an out-of-prefix key,
an incomplete object list and a truncated sample. The previous cache survives
each refusal or incomplete response.
`TestDelegatedCoreOperations/isolated_FTP_provider_authority` covers a
machine refresh with a directory listing, recursive listing and file sample.
Revocation before a nested listing or sample refuses the next operation.
An incomplete listing or sample preserves the prior cache.
`TestRuntimeCredentialChecksExpectedRevisionAndAuthorityBeforeRenewal` uses a
synthetic token endpoint to exercise credential revision comparison and denial
immediately before renewal.

## Saved Git branch discovery

Branch discovery requires current data source read permission for the saved Git
source. The isolated executor checks the initiating grant, access credential,
source revision, and provider credential before contact and again before
returning branches. The guarded transports support saved Git HTTPS and SSH
credentials and verified GitHub and GitLab repository bindings. A legacy OAuth
source needs a verified repository binding before delegation can use it.

The synthetic branch fixture checks REST and both MCP versions, Git HTTPS and
SSH, and denial before a second provider request when delegated access expires.

## Saved provider repository selection

Repository selection requires current read and update authority on the exact
saved source. Core verifies the selected GitHub App repository or GitLab
project, stores the selection inactive, and tests it on the isolated connector
executor. Each provider request checks the initiating grant and saved binding.
A successful probe can activate only the tested revision. Core preserves the
source name, base path, and read-only setting.

GitLab selection uses the verified instance and account in the source's OAuth
credential. Renew an expired credential in Core before retrying delegated
selection. The synthetic GitHub and GitLab fixtures cover both MCP versions.
The GitLab fixture also checks REST parity and denies the request if consent
expires after provider lookup and before the Git probe.

## Attaching a shared GitLab connection

Attachment checks current update permission on the saved source and verifies its
exact project through the organization's GitLab OAuth grant. Core pins the
shared credential revision, saved project revision and GitLab instance across lookup and attachment.
It preserves the source's project and read-only setting. The isolated executor
tests the new binding before Core activates the source. Renew an expired shared
credential in Core before retrying attachment.

## Stripe schema refresh

The delegated worker builds Stripe's fixed catalog from the saved test or live
source. The source must be active and read-only with active credential metadata.
An OAuth grant must match the saved mode and identify a Stripe account. Core
pins the connection configuration and credential revision and rechecks the
initiating grant before projection and cache publication. The worker uses a
dedicated queue and needs no connector executor, decrypted credentials or
provider request. An expired Stripe access token can remain expired. Saved
lists use their own provider authorization and renewal path.

`TestDelegatedCoreOperations/Stripe_schema_projection_authority` covers an
authorized user with an expired Stripe token and a machine with a restricted
key. The fixture fails if schema work asks for a runtime credential or a
connector executor. A changed mode or credential revision, expired Core
access, revoked Stripe grant or a catalog over the configured quota preserves
the previous cache. Repeat this queue and cache check on the installed #326
candidate.
[Core acceptance fixture](../service/mcpauthsvc/e2e/delegated_stripe_schema_test.go).

## Saved-query execution

A delegated user or machine with `queries:execute` can run a saved HTTP,
MySQL, PostgreSQL, HubSpot, Stripe, S3, FTP, Generic Git HTTPS or SSH, managed
GitHub, managed GitLab OAuth, selected-file Google Workspace, bounded BigQuery
or Snowflake table read, or MongoDB single-collection read.
The control plane resolves the saved operation, destination and credential.
The isolated executor checks the current OAuth grant, access credential, query,
source and credential revision before dispatch and follow-up requests. Handoff
requires the exact connection revision used to resolve the credential. Core
rechecks before releasing the result. The response omits upstream headers and
non-success response bodies. Bounded HTTP file responses include metadata.
Other connector types and saved writes require a native principal.

`TestDelegatedCoreOperations/isolated_saved_query_provider_authority` exercises
allowed user and machine dispatch, denial on a sibling query and a saved write,
changes to the saved query or credential, permission removal, revocation
between requests or during the final response, and an incomplete response.
It checks that refused or incomplete results leave no query history. The
deployed pipeline paths have their own provider authorization boundaries.
`TestPaginationRechecksAuthorityBeforeNextPage` denies the next page and
discards the partial HTTP result.
`TestDelegatedCoreOperations/isolated_MySQL_provider_authority` verifies the
saved MySQL read, static credential rotation before dispatch, access expiry
after beginning a read-only transaction, and denial of a saved write.
`TestMySQLProviderAuthorityChecksDriverDispatch` verifies that MySQL checks
authority when opening a connection, on an existing pooled connection, and
between preparing and executing a parameterized statement.
`TestDelegatedCoreOperations/isolated_PostgreSQL_saved_query_authority` covers
allowed user and machine reads, refusal of a saved write, and a query revision
change before dispatch. It observes the open read-only transaction in PostgreSQL
before expiring access. The statement is refused and query history is unchanged.
`TestPostgresRetainedSQLStream` also verifies that the connector retains no
result when authority is lost after PostgreSQL prepares the read-only export.

`TestDelegatedCoreOperations/isolated_HubSpot_provider_authority` covers a
user's saved list with a cursor and a machine's saved search. It verifies
that a saved write is refused and refused reads leave no query history.
HubSpot accepts a renewed credential only for the same portal. Guarded token
exchange and CRM requests use the official HubSpot API origin. The connector
checks each properties, custom schema, list or search request. Each saved list
or search returns one bounded page. A saved cursor is sent to the same API.
If the Core grant expires during a successful same-account renewal, Core
persists the rotation and withholds the credential from CRM calls.
[HubSpot OAuth token fields](https://developers.hubspot.com/changelog/additional-details-returned-when-generating-oauth-access-tokens)

Stripe saved lists require a read-only source and its matching test or live
credential. OAuth renewal must keep the original account in the saved mode.
Each saved list uses one bounded request to the Stripe API and can carry an
explicit `starting_after` value.
`TestDelegatedCoreOperations/isolated_Stripe_saved_query_authority` uses a
synthetic connector and OAuth provider with the Core route and restricted
executor. It covers same-account renewal, machine access, a mode change
after handoff, a connection revision change during handoff, revoked access
during the response, and an incomplete page. Refused reads leave no query
history. `TestGuardedStripeChecksEachPageAtDispatch` and
`TestRefreshChecksAuthorityAtDispatch` exercise the real Stripe SDK and OAuth
client's dispatch checks with synthetic transports.

S3 saved reads use the stored static credential, bucket and prefix. The
connector uses the stored endpoint or the regional AWS endpoint and makes
one attempt per request. Redirects are refused. The S3 fixture checks allowed
object reads, refusal of a different bucket and saved writes, credential
revision changes at handoff, revocation during the response and a truncated
object. Refused reads leave no query history.
`TestGuardedReadUsesRegionalEndpointInsteadOfAmbientOverride` verifies that
ambient SDK endpoint settings cannot change the destination.

FTP saved reads use the stored static credential and a file path under the
saved base directory. Core checks control writes and passive data dials.
Passive data uses the control peer's address and the negotiated port.
`TestDelegatedCoreOperations/isolated_FTP_provider_authority` uses local
plaintext FTP to exercise the route and scoped executor. It covers refusal
before password transmission or the passive data connection, credential
revision changes at handoff, revocation during a response, and an incomplete
transfer. Refused reads leave no query history. The same fixture verifies
that a PASV reply cannot choose another host and that saved writes are denied.
`TestGuardedFTPSRevocationStopsEncryptedLogin` uses a verified synthetic
certificate to check refusal before password transmission over FTPS.

## Shared GitLab connection disconnect

Core revokes the exact stored organization credential, disables its attached
sources, and writes the credential lifecycle audit in one transaction. A
delegated user needs change consent and organization-wide update permission.
Before sending the best-effort GitLab revocation, Core rechecks the caller's
authority and that the same revoked credential revision is still selected.
Local revocation remains committed if the provider call is refused or fails.
Delegated results return saved metadata with provider diagnostics omitted.

## Alert destination tests

Each test job binds its saved destination and recipient to the original
delegated grant. Slack jobs also bind the active installation credential
revision. The worker checks that revision before credential release and
webhook dispatch. Reconnecting Slack requires a new test request. Slack
incoming-webhook credentials have no unattended renewal path.

SMTP checks authority before opening the connection, sending the envelope,
writing the message and submitting it. The next recipient has a separate job
and rechecks the original grant. A job that loses its acknowledgement or is
interrupted during submission cannot be retried automatically. A confirmed
Slack rate limit may reschedule the test.

`TestDelegatedCoreOperations/queued_alert_destination_tests` exercises the
route, River job and real Slack credential and webhook clients with a synthetic
transport. It covers permitted sends, changed destinations and credentials,
revocation after credential release and between email recipients, an
unconfirmed Slack send, and a confirmed rate limit.
`TestDelegatedNotificationChecksSMTPDispatch` observes actual SMTP commands
on loopback. It proves that revocation after recipient acceptance prevents
DATA, revocation after writing prevents submission, and a disconnect after
the terminator leaves the outcome unconfirmed.

## Draft proposal refresh

Each refresh binds the original grant and access credential to one member's
saved PR or MR, repository selection, source configuration and credential
revision. The isolated executor checks its active claim and the saved binding
at provider dispatch. The worker checks authority again before updating the
draft. A failed or partial read preserves the prior proposal state. A
delegated job can read the provider only on its first attempt. Later attempts
can persist terminal state if the journal write failed. Request a fresh
refresh to read the provider again.

A GitHub App refresh requests one repository's pull-request read permission.
GitLab OAuth renewal can advance the revision of the same credential. Core
persists a confirmed rotation before rechecking authority for the repository
lookup and merge request. The merge-request lookup uses the selected project
ID. The result must match the saved proposal and available repository and
branch identities.

`TestDelegatedCoreOperations/queued_GitHub_draft_proposal/refresh_an_existing_proposal`
exercises the route, River arguments, restricted executor and synthetic
provider endpoints. The GitHub cases cover the old queue, changed credentials,
revocation before the lookup and while it runs, a mismatched repository, and a
truncated HTTP response containing a complete JSON object. The GitLab cases
cover a successful renewal, revocation during renewal, and revocation between
the project lookup and the merge-request read.

## Observed Proof receipt publication

Compilation queues publication for an active Proof mapping with checks enabled.
The job binds the immutable receipt and original delegated authority to the
saved repository and credential revision. GitHub App tokens request pull
request read and check write permissions on that repository. GitLab renewal
can advance the revision of the same OAuth credential for the authorized job.
Core verifies the receipt, active mapping and current authority at each
provider request, including check and note pagination and the GitLab merge
request reread before a write.

Core records a pending creation before sending a check or note. A lost
acknowledgement leaves this record in place across attempts and replacement
jobs. Later attempts look for the matching external identity and provider
author. They can update the verified item. When the item remains absent,
creation stays pending. A confirmed provider refusal permits another attempt.

`TestDelegatedObservedProofPublication` exercises the route, queue, worker and
provider adapters. It covers changed credentials, revocation, a confirmed
GitHub rate limit and a truncated creation response. Reconciliation checks
the app identity and confirms the intended check without a second create. The
GitLab cases cover OAuth renewal across monitoring attempts and revocation
between listing notes and rereading the merge request.

## GitHub pipeline creation proposals

Delegated creation binds the project, proposed file, proposal branch and
saved request to the original grant and exact GitHub App installation,
repository, connection configuration and credential revision. Core checks
them before token mint and release, each Git preflight, clone and push, and
each GitHub pull-request call. The executor refuses to overwrite an existing
pipeline definition. If publication loses authority or the pull request
write is unconfirmed after a push, the branch stays available for recovery.
An explicit retry uses a new attempt and the current credential revision for
the same creation, destination and branch.

`TestDelegatedCoreOperations/queued_GitHub_draft_proposal/create_a_pipeline_proposal`
exercises the route, River arguments, scoped executor, synthetic Git remote
and GitHub requests. It covers permitted creation, refusal to overwrite an
existing file, revocation before token release or before a pull-request write,
changes to the saved request and credential revision, and an unconfirmed write
with a recoverable Git branch.
It also verifies retirement of a legacy job and that an explicit retry
prevents the previous attempt from changing the current result.

## Plain Git proposal branches

Draft and creation jobs bind the original grant and access credential to the
saved attempt, source, credential revision, repository, configuration and
base ref. Core checks that binding before releasing the static credential
and rechecks it in the isolated executor before preflight, each clone
attempt and push. A confirmed push records the proposal branch and commit.
An unconfirmed push stops automatic retries and leaves the branch available
for inspection. An explicit creation retry can use the current revision of
the same credential for the original destination and branch.

`TestDelegatedCoreOperations/queued_GitHub_draft_proposal/create_a_pipeline_proposal/plain_Git_draft_and_creation_provider_calls`
uses an owned bare Git repository. It checks allowed draft and creation
pushes, revocation and credential rotation before preflight, revocation
before the fallback clone or push, and a push that updates the proposal
branch before returning failure. The tracked branch stays at its original
commit and no provider review object is recorded. An explicit retry pins
the new revision and fences the previous attempt.

## GitLab draft and creation publication

Saving project repository settings records the exact managed GitLab
repository, its provider account, and the organization OAuth credential when
the connection has both `write_repository` and `api`. The binding requires an
active writable data source that is still attached to that connection and an
HTTPS destination that matches the saved project backend. Saving a different
repository replaces the old binding. An ordinary revision change on the same
credential keeps its identity. Saving an eligible connection replaces a legacy
GitLab publication identity on the project. [GitLab OAuth scopes](https://docs.gitlab.com/integration/oauth_provider/)

A GitLab backend can serve reads without a publication binding. The draft
and creation routes require the binding before publishing.

`TestGitLabProjectProposalBindingRequiresExactScopedConnection` covers both
missing scopes, credential revision, a stale connection attachment, saved
destination changes, and replacement of a legacy identity.

Credential preparation checks the exact saved source, configuration, account,
and credential revision before renewal. It accepts a new revision of the same
credential only after rechecking authorization and confirming both required
scopes. Renewal and lookup require the OAuth client’s configured GitLab
instance to match the saved repository. Lookup uses the numeric project and
requires the returned clone URL to match the saved HTTPS destination before
releasing the credential.

`TestGitLabPublicationCredentialRenewal` uses disposable PostgreSQL and a
synthetic GitLab HTTPS endpoint. It checks allowed renewal, a changed OAuth
issuer, revoked authority before and during renewal, revocation during
repository lookup, and reduced scopes. The test injects the authorization
decision at credential preparation.
A renewal that has already reached GitLab keeps the rotated grant in storage,
even if authorization has since been lost. The resolver withholds the renewed
credential and makes no follow-up calls after a denial.

The draft and creation routes require a delegated publication binding before
queueing work. A GitLab backend with a retained native authority cannot switch
to the native executor under a delegated grant. Updated workers also retire
already queued unscoped jobs before resolving credentials.

`TestDelegatedCoreOperations/queued_GitHub_draft_proposal/create_a_pipeline_proposal/GitLab_requires_a_delegated_publication_binding`
covers both routes with and without a retained authority. It verifies that
Core leaves the draft editable and creates no provider job.
`TestPipelineGitPublishProposalWorkerRetiresUnscopedDelegatedGitLabJob`
checks worker denial with a previously admitted job.

The delegated job keeps its original River arguments and grant throughout
renewal. The isolated claim binds those arguments and the accepted credential
revision. It checks the current grant, provider binding and token expiry
before Git preflight, clone, push, each merge-request lookup page, and the
create or update request. Both merge-request projects must match the saved
numeric project. The tracked branch remains unchanged.

`TestDelegatedCoreOperations/queued_GitHub_draft_proposal/create_a_pipeline_proposal/isolated_GitLab_publication`
uses a disposable database, a restricted executor role, a local bare Git
repository and a synthetic GitLab HTTPS endpoint. It covers permitted draft
and creation publication, revocation before and during renewal, revocation
before preflight and push, revocation or credential changes between lookup and
merge-request write, a rejected write after a confirmed push, and an
unconfirmed write. An explicit retry uses the same branch and a new attempt.
It finds the existing merge request and updates it without another push. The
same fixture verifies that a native draft can publish through the managed
connection using current member authority.

`TestGuardedGitLabProposalLookupDiscardsPartialPages` and
`TestGuardedGitLabProposalWriteDistinguishesDenialAndUnknownOutcome` cover
partial reads and the distinction between pre-dispatch refusal and unconfirmed
writes at the adapter boundary.

## Manual runs and retained replay at connector handoff

The control worker rechecks the original delegated job and the resolved
source's saved configuration and credential revision before credential
resolution and before handing a query to the connector. Renewal can advance
the revision of the same credential. The broker rechecks the original grant
in the transaction that creates the isolated execution request. A retained
replay also rechecks the exact delivery, envelope and attempt it was admitted
to run. Refusals leave no normal completion-trigger work.

`TestDelegatedCoreOperations/queued_manual_pipeline_run` uses the real runtime
and a synthetic connector to verify successful execution, revocation after
the run starts, a changed source or credential before dispatch, and
revocation after a read. `TestConnector_QueuedAuthorityPreventsStatementOnAnOpenPool`
uses disposable PostgreSQL and proves that a denied check prevents a statement
even when the pool already has a live connection.

`TestDelegatedCoreOperations/queued_webhook_replay/provider_dispatch` runs a
retained event through the runtime to a synthetic connector. It verifies
allowed dispatch and verifies that replacing the retained envelope before the
provider call rejects the replay before the connector sends anything.

## Isolated manual run and webhook replay connector calls

The broker binds each manual query or S3 preparation request to the original
River job, running pipeline attempt and selected source. The isolated claim
checks the original OAuth credential and current pipeline permission, the
saved deployment target, and the source configuration and credential revision.
For a compiled deployment, admission selects the saved plan by digest. The
claimed run revalidates the plan against current bindings before provider work.
HTTP and PostgreSQL use that check at dispatch. HTTP rechecks follow-up
requests and the executor rechecks authority before returning a read. S3
checks every SDK HTTP request, including requests triggered by pagination.
The query claim still supports bounded retained files.

`TestDelegatedCoreOperations/isolated_manual_connector_provider_calls` covers
user and machine dispatch to synthetic HTTPS endpoints, an allowed retained
file, revoked or changed authority after handoff, denial before an HTTP
redirect, and withholding a result after revocation during the response. A
truncated provider response fails the run without publishing a result or
recording a query execution. The fixture also runs a captured deployment plan
and proves that losing its source binding before the run claim sends no
isolated request and makes no provider call.
`TestGuardedListObjectsDiscardsResultsWhenAuthorityIsRevoked` proves that the
S3 adapter stops before the next page and returns no partial list.

A delegated retained replay also binds the original grant to the delivery's
encrypted envelope and receiver policy. The isolated claim checks the current
River job and attempt, the version pinned in the run journal, and both trigger
update and deployed pipeline execute permission. The delivery keeps the
original authority binding as retry jobs advance. A refused attempt records a
rejected delivery and cancels its own run without releasing completion events.

`TestDelegatedCoreOperations/queued_webhook_replay/provider_dispatch/isolated`
uses synthetic HTTPS to check user and machine dispatch and refusal after
handoff when the grant, either permission, the attempt or the envelope changes.
It also covers an envelope change before a redirect and expiry during the
final response. Both cases withhold results from the run. A retry reaches the
isolated executor and succeeds after its original River job is removed, using
the retained grant and execution context from a synthetic first failure.

## MySQL queued pipeline reads

`TestDelegatedCoreOperations/isolated_MySQL_provider_authority/queued_pipeline_reads`
exercises manual runs and retained replay of a pinned historical pipeline
version through the restricted executor. Both principals can read from the
bound read-only source. The replay derives a MySQL statement parameter from
the retained event. A changed destination or credential revision after handoff
blocks connection. Revocation before connection, after MySQL acknowledges a
read-only transaction, or after it acknowledges statement preparation blocks
the next provider call. The rollback can still clean up the transaction.

A loopback proxy passes traffic to disposable MySQL and counts connections,
transaction starts, prepares, statements and rows. Revocation during the
result prevents its release. Truncating the response after forwarding the
first row fails the run. Refused or incomplete reads add no query history.
All 17 cases passed locally on Linux ARM64 with disposable databases. Carry
them into installed #326 acceptance.
[MySQL queued read fixture](../service/mcpauthsvc/e2e/delegated_queued_mysql_test.go).

## PostgreSQL queued pipeline reads

Guarded PostgreSQL queries prepare and execute on the same physical
connection. Core checks current authority before preparation and after the
server acknowledges it, before sending Bind or Execute. Parameterized
statements use the types returned by PostgreSQL. Rollback and statement
cleanup can still close work after refusal.

`TestDelegatedCoreOperations/isolated_PostgreSQL_saved_query_authority/queued_pipeline_reads`
covers manual runs and retained replay of a pinned historical pipeline on a
read-only source. The loopback fixture observes wire traffic to disposable
PostgreSQL. Both principals can read, and a changed configuration or
credential revision blocks connection after handoff. Revocation after
transaction start or preparation prevents execution. The fixture also revokes
authority during the result and cuts another result after the first row.
Core withholds those rows and records no completed query execution. All 18
queued cases passed locally on Linux ARM64. The baseline sent one Execute
message on each route after revocation at preparation. The guarded version
sent none. Carry these cases into installed #326 acceptance.
[PostgreSQL traffic fixture](../service/mcpauthsvc/e2e/delegated_queued_postgres_test.go),
[Shared queued SQL cases](../service/mcpauthsvc/e2e/delegated_queued_sql_fixture_test.go),
[PostgreSQL connector guard](../connector/sql/postgres/provider_authority.go).

## HTTP record, S3 and HubSpot sink effects

Delegated sink attempts recheck authority when the runtime claims or confirms
an effect in the durable ledger. The isolated executor checks the selected
destination and credential revision before provider I/O and checks authority
again before returning successful evidence. The HTTP record path checks its
write and its readback separately. S3 prepares the request before claiming a
write and uses a read-only object comparison to reconcile an existing claim.

`TestDelegatedCoreOperations/isolated_pipeline_sinks` uses the real pipeline
worker, broker, restricted executor and PostgreSQL effect ledger with synthetic
HTTPS destinations. HTTP cases cover a confirmed write and readback, refusal
before the write, refusal after the write and before readback, and withholding
a response after revocation during readback. A new write without confirmation
leaves the effect `in_progress` and blocks automatic retry. A matching read
can confirm an existing claim. A mismatch keeps the claim unresolved without
sending a replacement write. S3 cases cover preparation, write dispatch,
revocation after a write arrives, and reconciliation without a replacement
write. A mismatched object or revoked grant leaves the existing effect
`in_progress`. These S3 cases use a buffered object.

HubSpot pins the saved destination and portal through renewal, checks the
property read and each upsert batch, and checks authority again before
releasing results. When the executor has batch evidence, canceled and failed
runs retain aggregate counts of acknowledged, unknown and undispatched
inputs. If a batch may have arrived
without a complete acknowledgement, the effect stays `in_progress` and the
run reports `sink_acknowledgement_uncertain`. Automatic retry stops. A later
attempt with the same effect identity cannot repeat the write from an
unconfirmed ledger claim.

`TestDelegatedCoreOperations/isolated_pipeline_sinks/hubspot` uses Core's real
manual worker, the restricted executor and a synthetic HTTPS HubSpot
provider. It covers allowed dispatch and renewal, a credential revision
change after handoff, revocation before dispatch and during renewal, refusal
between batches, and loss of authority during the final acknowledgement.
When the provider drops batch two's acknowledgement, the run stores 100
confirmed, 100 unknown and one undispatched input. Redelivering the job sends
no writes. `TestRecoveredWebhookFinalizesRecordedSinkUncertaintyWithoutRetry`
checks webhook finalization for an already-recorded sink failure.
`TestDelegatedCoreOperations/queued_webhook_replay/provider_dispatch/isolated/hubspot_sink`
uses retained event rows and the same restricted executor. A machine replay
confirms all three batches. Expiry between batches rejects the delivery and
cancels the run with exact counts and no completion trigger. A lost
acknowledgement records `provider_outcome_uncertain` without creating a retry
job. The delivery API returns that reason without exposing record contents.

## PostgreSQL sink acknowledgements

For a guarded PostgreSQL sink, a connection failure after statement dispatch
can leave the write committed. Core records the outcome as uncertain, keeps the
effect claim `in_progress` and disables automatic retry. A server constraint
rejection keeps its existing classification. An acknowledged write closes the
claim only while the initiating authority remains current.

The delegated PostgreSQL sink fixture uses manual runs and retained webhook
replay with retry enabled. It interrupts the connection after PostgreSQL
finishes the implicit transaction. The replay's write returns a row before
the interruption. A separate connection sees the committed row, while Core
stores `sink_acknowledgement_uncertain` and the webhook delivery reports
`provider_outcome_uncertain`. Redelivery sends no second write. The same
fixture covers a confirmed write and revocation after statement preparation
or after the database commits. All eight sink cases passed on Linux ARM64.
The baseline scheduled a retry after the committed webhook write lost its
acknowledgement. The guarded version kept the first attempt terminal and
queued no retry.

A separate executor subprocess also exits after the PostgreSQL write commits
and before it records the broker response. The manual and replay cases expire
the claim and redeliver the execution request. A third case covers the caller
timing out before that redelivery. The broker reports both outcomes as
uncertain for delegated sink writes. Core leaves the effect claim unresolved
and suppresses webhook retries. A recorded query failure keeps its own
classification. Carry both interruption cases into installed #326 acceptance.
[PostgreSQL sink fixture](../service/mcpauthsvc/e2e/delegated_queued_postgres_sink_test.go),
[PostgreSQL acknowledgement handling](../connector/sql/postgres/provider_authority.go),
[broker response handling](../service/executionbroker/broker.go).

## MySQL sink acknowledgements

Delegated manual runs and retained webhook replay use the saved destination
and credential revision. Changing either after executor handoff blocks the
connection. Expiry after preparation blocks statement execution. Expiry after
commit keeps the claim unresolved even when MySQL sends an OK packet.

The MySQL fixture commits a parameterized `INSERT ... SELECT` during a manual
run and a CTE `UPDATE` during replay. It drops the server's OK packet after
each InnoDB commit. An independent connection confirms the write. Core keeps
the effect claim `in_progress` and reports
`sink_acknowledgement_uncertain`. Replay records `provider_outcome_uncertain`
and queues no retry. Redelivery sends no second write. The baseline queued a
retry after this commit. A server rejection or a driver refusal before sending
the write keeps its existing classification. Carry these checks into installed
#326 acceptance. Qualify effects from row-returning statements separately.
[MySQL sink fixture](../service/mcpauthsvc/e2e/delegated_queued_mysql_sink_test.go),
[shared SQL sink checks](../service/mcpauthsvc/e2e/delegated_queued_sql_sink_fixture_test.go),
[MySQL acknowledgement handling](../connector/sql/mysql/provider_authority.go).

## Plain Git HTTPS schema refresh and saved reads

Schema imports and saved queries use distinct executor kinds. Git sources
need a saved HTTPS repository, an explicit default branch and an active
static Git credential. The claim binds the configuration and credential
revision. Saved reads also pin the saved statement and query revision.
The executor obtains the exact branch from the saved statement or the source
default and fetches its `refs/heads/` ref, even when a tag has the same name.

Native Git contacts a temporary loopback endpoint. Core validates each
discovery or upload-pack request against the current claim then sends it to
the saved HTTPS repository using the vetted network policy. The relay
rejects redirects and waits for each bounded provider response to complete
before passing it to Git. A truncated fetch cannot replace a cached schema
or produce saved query history.

`TestDelegatedCoreOperations/isolated_Git_HTTPS_provider_authority` covers
successful schema refresh and saved reads through the restricted executor.
It also covers config, credential and saved statement changes after handoff, grant expiry
between discovery and upload-pack, a truncated provider response and saved
write denial. `TestGuardedGitHTTPSClone` covers early denial, exact branch
selection and the case where a valid Git payload arrives in a truncated
HTTP response. `TestGuardedGitHTTPSRelayRejectsWriteAndOtherPaths` covers
the relay's route restrictions.

## Plain Git SSH schema refresh

Generic Git over SSH requires a saved repository URL with an explicit SSH user,
an explicit default branch, an active static Git key and saved `known_hosts`
entries. Core binds the full saved configuration and credential revision to the
import attempt and uses a dedicated queue and executor kind. Native Git fetches
only the selected branch. OpenSSH verifies the saved host key and authenticates
with the saved key, including encrypted keys. A single-use loopback proxy opens
the connection under the configured destination policy. Core checks current
authority before DNS, before opening the provider socket and before forwarding
bytes during authentication and pack transfer. The proxy uses `/bin/bash` and
the installed OpenSSH client. [OpenSSH client configuration](https://man.openbsd.org/ssh_config).

`TestDelegatedCoreOperations/isolated_Git_SSH_provider_authority` checks a
machine schema refresh through the dedicated queue, a changed repository after
handoff, revocation during SSH authentication and a truncated pack. A failed
refresh preserves the previous schema. The fixture runs Git and OpenSSH with a
synthetic SSH server and an encrypted private key.
[Core acceptance fixture](../service/mcpauthsvc/e2e/delegated_git_ssh_provider_test.go).

## Plain Git SSH saved reads

Core pins the saved statement and query revision in addition to the repository
configuration and credential revision. Direct and isolated execution use the
same guarded SSH transport. Permission to execute the saved query admits a
file read under the saved base path and branch. A saved write fails before
handoff.

The saved-read cases of `TestDelegatedCoreOperations/isolated_Git_SSH_provider_authority`
cover user, machine and direct execution, changed credential and statement
revisions, revocation during pack transfer and truncated results. Failed reads
return no rows and leave execution history unchanged. `TestGuardedGitSSHClone`
also checks saved host keys, refusal before opening a provider socket, and a
tag with no corresponding branch. Carry both SSH cases into installed #326
acceptance. [Transport fixture](../pkg/repostore/guarded_ssh_test.go).

## Plain Git queued pipeline reads

The isolated executor binds Generic Git reads to the current source
configuration, credential revision and exact manual run or replay attempt.
It fetches through the same HTTPS and SSH relays used for saved queries.
The replay fixture verifies the retained delivery, envelope and pinned run.

The HTTPS and SSH provider fixtures each exercise manual runs and retained
replay. A valid read records the expected synthetic CSV row. Changed source
configuration or credential revision stops before provider contact. Revocation
after HTTPS discovery or during SSH authentication prevents the next call.
Revocation during SSH pack transfer and truncated responses leave no query
history. Carry these cases into installed #326 acceptance.
[HTTPS fixture](../service/mcpauthsvc/e2e/delegated_git_provider_test.go),
[SSH fixture](../service/mcpauthsvc/e2e/delegated_git_ssh_provider_test.go).

## Plain Git queued sinks

Manual runs and retained replay can write a file to the saved HTTPS or SSH
repository and default branch. The operation must run as a sink with an active
static credential. SSH requires a saved login, private key and trusted host
key. Writes requested as sources and overrides to another branch stop before
credential resolution.

The executor checks authority at branch discovery and before sending the push.
It accepts a single ref update from the exact tip it fetched to the new local
commit. If the branch changes or disappears, the push cannot replace or
recreate it. The HTTPS relay verifies the ref and both commit IDs before it
sends the bounded transfer. For SSH, Core starts native Git with one explicit
ref update and the expected old commit. It rechecks authority as the relay
forwards SSH packets for authentication, the repository command and the push.

A confirmed update closes the sink effect. A known provider rejection returns
a failed write. Lost acknowledgement or authority revoked after dispatch leaves
the claim unresolved and prohibits automatic retry. The fixture verifies the
remote commit and its file separately from Core's completion record.
[Git transport](../pkg/repostore/guarded_push.go),
[queued sink fixture](../service/mcpauthsvc/e2e/delegated_queued_git_sink_test.go).

Because the SSH stream is encrypted, Core treats an interrupted connection as
uncertain once the provider socket is open. An initial refusal stops before
opening that socket. The SSH fixture verifies the saved host and encrypted key,
refusal before connection, revocation during authentication, a changed branch
tip, and loss of the reply after the provider has written the file.
[SSH transport fixture](../pkg/repostore/guarded_ssh_test.go).

On Linux, the manual and replay cases transfer a binary file through several
encrypted retained chunks. The sealed manifest and the committed file match
the original length and SHA-256 digest. If replay loses the push response,
it keeps the effect unresolved and sends no second update. A separate
transport case sends a pack larger than Git's default HTTP post buffer and
verifies that the relay forwards one receive-pack request.
[Transport fixture](../pkg/repostore/guarded_https_push_test.go).

## Managed GitHub schema refresh

The schema job pins the GitHub App installation and account to the saved
repository and credential revision. Core checks that binding before minting
and releasing a token, before each Git HTTPS request, and before replacing
the schema cache. The token must grant contents read access to that one
repository. GitHub may also return metadata read access. The executor uses
the saved branch or the default branch reported for that exact repository.
[GitHub installation token API](https://docs.github.com/en/rest/apps/apps#create-an-installation-access-token-for-an-app)

`TestInstallationTokenForRepositoryReadChecksExactScope` exercises the
GitHub API client against synthetic responses. It checks the requested
scope, rejects extra permissions, repository access and incomplete responses,
and verifies that a refused grant sends no request.
`TestDelegatedCoreOperations/isolated_GitHub_file_provider_authority/schema_*`
uses the scoped executor and a synthetic TLS Git backend. It covers a
successful refresh, installation replacement, revocation during token
issuance and between Git requests, repository removal, token expiry, and an
incomplete response. The fixture verifies the saved GitHub URL and branch
before routing the fetch to its loopback Git backend.

## Managed GitHub saved reads

The saved-query route binds the revision and statement of the selected query,
the data source configuration and credential revision, and the GitHub App
installation, account and token expiry. Core rechecks the grant and
installation during token mint, at each Git request, and before returning
rows or recording execution history. A saved statement can select its own
branch. Otherwise Core uses the saved source branch or the default branch
reported for the exact repository.

`TestDelegatedCoreOperations/isolated_GitHub_file_provider_authority/saved_*`
checks allowed machine and user reads, changed statements and credentials,
installation replacement, repository removal, token expiry, and revocation
during token mint, between Git requests, and during the final fetch. It also
covers truncated responses and saved write denial. The fixture checks the resolved GitHub URL before using its
synthetic TLS backend. Denied and incomplete reads return no rows and write
no execution history.

## Managed GitHub queued pipeline reads

Before token mint, Core resolves the installation, account and repository from
the saved pipeline data source. It asks GitHub for contents-read access to that
repository and checks the binding before releasing the token. The control
process sends the saved repository configuration and token expiry to a
dedicated executor request kind. The restricted executor checks the current
pipeline authority, credential revision, installation, active repository
selection and token expiry before each Git HTTPS request. It derives the
clone URL and branch from the saved repository and scoped token metadata.

The manual-run cases in `TestDelegatedCoreOperations/isolated_GitHub_file_provider_authority`
cover both principals, a repository removed before token mint, an installation
change during mint and after handoff, token expiry, removal between Git
discovery and fetch, revocation during the fetch response and a truncated pack.
All ten manual-run cases passed locally on Linux ARM64 with synthetic Git
responses and disposable PostgreSQL. The retained-file case verified a sealed
file with Linux process limits. Carry the manual and retained replay cases
into installed acceptance.
[Core acceptance fixture](../service/mcpauthsvc/e2e/delegated_github_file_read_test.go),
[Pipeline connector claim](../postgres/migrations/000024_delegated_pipeline_connector.up.sql).

## Managed GitLab schema refresh

The schema job pins the saved instance, project, branch, credential revision
and OAuth account. Core checks that authority before renewal and accepts a
renewed credential only when the same grant advances the source revision.
It verifies the active token's account with GitLab before looking up the
project, confirms the exact clone URL, and uses the saved branch when set.
The isolated executor checks the current account, scopes, and credential
expiry before Git requests. [GitLab OAuth scopes](https://docs.gitlab.com/integration/oauth_provider/)

`TestDelegatedCoreOperations/isolated_GitLab_file_provider_authority/schema_*`
uses an attached organization OAuth grant, a restricted executor role and a
synthetic TLS GitLab instance under a configured path prefix. It covers
successful refresh with a current and renewed token, a changed instance or
account, reduced scopes, revocation before and during renewal, and changes
after handoff. It also checks that revocation after discovery stops the
fetch, a different clone path is refused, and a truncated pack preserves
the previous cache. A dispatched renewal keeps the rotated grant in storage.

## Managed GitLab saved reads

The saved-query route binds the selected statement and source revision to
the GitLab project and OAuth account. A renewal may advance the credential
and source revisions together. Core verifies the active token's account
before resolving the exact project and checks the current grant and
credential at every Git request. The executor fetches the branch named in
the saved query or the saved source's default branch.

`TestDelegatedCoreOperations/isolated_GitLab_file_provider_authority/saved_*`
checks allowed machine and user reads, a saved branch override, renewal,
changed account and credential state, a changed saved statement, expired
access, revocation during renewal or before a follow-up, and truncated Git
data. Denied and incomplete reads return no rows and write no execution
history. Delegated saved writes are refused before contacting GitLab.

## Managed GitLab queued pipeline reads

Core pins the saved instance, project configuration and OAuth account before
resolving credentials for a queued read. It renews the token on the saved
instance, verifies the account and checks the exact project and clone URL
before dispatch. A renewal can advance the saved credential and connection
revisions for the same grant. The restricted executor uses a separate request
kind and rechecks the saved configuration, account, scopes, token expiry and
current run authority before each Git HTTPS request and result release.

The manual-run cases in `TestDelegatedCoreOperations/isolated_GitLab_file_provider_authority`
cover both principals, guarded OAuth renewal, revocation before and during
renewal, wrong instance or account, clone-path substitution, changed project
or account after handoff, reduced scopes, token expiry, revocation between
Git requests, and truncated responses. The write case refuses the operation
before contacting GitLab. All 15 manual-run cases passed locally on Linux
ARM64, including a sealed retained file with Linux process limits. Carry the
manual and retained replay cases into installed #326 acceptance.
[Core acceptance fixture](../service/mcpauthsvc/e2e/delegated_gitlab_file_read_test.go),
[Pipeline connector claim](../postgres/migrations/000024_delegated_pipeline_connector.up.sql).

## Managed Git retained webhook replay

The `replay_*` cases in the GitHub and GitLab fixtures admit the replay
through the HTTP route and use a retained encrypted event to select the file.
The broker handoff must reference the original replay job, the delivery and
the pinned historical pipeline version. Both providers allow user and machine
reads and stop before Git fetch if the trigger grant is removed after handoff
or the envelope changes after discovery. GitHub refuses a replaced installation
and withholds a response if the Core grant is revoked during fetch. GitLab
allows same-account OAuth renewal and refuses a changed account or revocation
during renewal. Refused attempts reject the delivery without emitting normal
completion work. A truncated Git pack fails the run. Neither refusal nor a
truncated pack records a completed query execution.

All 16 replay cases passed locally on Linux ARM64 with synthetic Git
endpoints and disposable PostgreSQL. Both retained-file cases verified a
sealed file with Linux process limits. Repeat the cases against the installed
#326 candidate.
[GitHub fixture](../service/mcpauthsvc/e2e/delegated_github_file_read_test.go),
[GitLab fixture](../service/mcpauthsvc/e2e/delegated_gitlab_file_read_test.go),
[Retained delivery fixture](../service/mcpauthsvc/e2e/delegated_queued_read_fixture_test.go).

## Google Workspace schema refresh

Core pins the saved source configuration, selected-file OAuth grant, account
subject and credential revision. It checks delegated authority before the
token exchange and again before the identity lookup. A successful renewal
must resolve the same subject before Core stores the new credential revision.
If the token response or identity check is incomplete, Core leaves the prior
grant in place and releases no runtime credential. If Google rotated the
refresh token during such an attempt, the connection may require consent again.

The isolated executor checks the current authorization, configuration,
credential revision, account, scopes and expiry before each page of Drive file
metadata. It follows at most 100 pages under the schema item and byte budgets.
Losing the caller's delegated authority or receiving an incomplete result
cannot replace the prior inventory. A successful Workspace reconnect, local
OAuth revocation, a confirmed invalid grant, deletion or restoration clears
the [file inventory](data-sources/GOOGLE_WORKSPACE.md#file-inventory-and-saved-results)
and retires the pending refresh in the same transaction. An in-flight result
from that attempt is discarded.

Native Workspace refresh reads one page. It checks the current import attempt
and requests the credential revision it loaded. `TestWorkspaceInventoryLifecycle`
covers reconnect before dispatch, during credential lookup and during a read,
late refresh failures, rollback and isolation between organizations.

`TestWorkspaceOAuthRenewalUsesPinnedGrantAndRechecksDispatch` verifies renewal
and credential claim fencing on PostgreSQL. `TestDelegatedCoreOperations/isolated_Workspace_schema_authority`
exercises the HTTP route, River job and restricted executor with synthetic
OAuth and Drive endpoints.

## Google Workspace saved reads

Core binds the saved statement and source configuration to a selected-file
grant for the same Google account. The restricted executor uses those saved
Drive list options, file IDs, worksheet ID and range. It rechecks current
authority and credential expiry before the first call, between metadata and
content requests, and before returning a result. The same-account renewal
boundary is shared with schema refresh.

`TestDelegatedCoreOperations/isolated_Workspace_saved_query_authority` covers
Drive list and download, Sheets values, and Docs and Slides reads and PDF
exports. It exercises scoped user and machine execution, saved-write and
sibling-query denials, changed statements and bindings after handoff,
revocation during renewal and between provider requests, and an incomplete
HTTP response. Denied and incomplete reads return no data or execution
history. Successful PDF exports return bounded file metadata to the caller.

Sheets values requests use the saved numeric worksheet ID and rectangle.
The provider must return the expected spreadsheet and match a single grid
filter before Core returns values. A title reassigned after metadata cannot
change the selected worksheet. Synthetic saved-query checks cover foreign
spreadsheets and grids, missing or extra matches, inconsistent coordinates,
partial replies, and revocation before result publication. A separate SDK
fixture verifies revocation before a retry.
[Google Sheets read by data filter](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/batchGetByDataFilter),
[retry fixture](../pkg/googleworkspace/client_test.go).

## Google Sheets worksheet sinks

Queued manual runs and retained replay resolve the saved Workspace grant and
check the credential revision and connection settings. Renewal verifies the
same Google account and selected-file scopes. A write operation in a source
step is refused before credential resolution.

The saved spreadsheet ID, numeric worksheet ID and bounded rectangle go into
one RAW update. A worksheet title change cannot redirect the update. Core
checks the returned spreadsheet, grid range and updated cell count before
closing the write claim. A partial reply, foreign grid or lost reply leaves
the claim unresolved and suppresses automatic retry.
[Google Sheets update by data filter](https://developers.google.com/workspace/sheets/api/reference/rest/v4/spreadsheets.values/batchUpdateByDataFilter).

The isolated fixture covers an allowed write after a title reassignment,
provider refusal, partial and lost acknowledgements, config and credential
changes after handoff, and revocation during renewal, after metadata and after
the update. It checks that redelivery after an uncertain outcome sends no
second write. The source step also checks that a title reassignment preserves
the selected worksheet. A foreign grid or revocation before returning source
values blocks the sink. Carry these checks into installed #326 acceptance
with the target Workspace OAuth grant.
[Queued worksheet fixture](../service/mcpauthsvc/e2e/delegated_queued_worksheet_test.go).

## Buffered Google Drive sinks

Core uses the saved selected-file OAuth grant and checks authority before
folder or file metadata, before the upload and after the acknowledgement.
It resolves a create destination to the concrete folder ID returned by Drive.
An update sends only file content to the saved file ID. Each buffered upload
uses one multipart request.

For a create, the reply must identify the new file and its selected parent.
For an update, the reply must identify the saved file. Core checks the
acknowledged size and any SHA-256 checksum Drive returns. A missing reply or
mismatched file, parent, size or checksum leaves the write claim unresolved
and suppresses automatic retry.
[Drive multipart uploads](https://developers.google.com/workspace/drive/api/guides/manage-uploads#multipart),
[Drive file metadata](https://developers.google.com/workspace/drive/api/reference/rest/v3/files).

The queued fixture covers manual runs and retained replay with synthetic
Drive metadata and exact uploaded bytes. It checks refusal before upload,
revocation after metadata or after upload, uncertain acknowledgement and
redelivery. Carry these checks into installed #326 acceptance.
[Queued Drive fixture](../service/mcpauthsvc/e2e/delegated_queued_drive_sink_test.go).

## Streamed Google Drive transfers

Delegated Drive downloads check current authority after the complete body and
before sealing the retained file. Uploads use the verified retained bytes and a
single session at the Drive HTTPS origin. Core validates the returned session
URL against the saved upload endpoint before sending any content. It checks
authority for every chunk and accepts the next offset only when the reply
acknowledges the full preceding chunk. The final request waits for the retained
size, digest and end of input to agree.

A confirmed reply verifies the file or parent, uploaded size and any checksum
Drive returns. A changed session, partial range, missing reply or lost authority
after session initiation leaves the claim unresolved. Core sends each chunk
once and keeps the session URL out of run results.
[Google Drive resumable upload protocol](https://developers.google.com/workspace/drive/api/guides/manage-uploads#resumable).

The queued fixture sends two chunks through a restricted executor. Manual
runs and retained replay check exact content, refusal of a foreign session,
revocation between chunks, and no new upload on redelivery after a lost final
reply. The download cases check that a revoked or incomplete read leaves no
sealed file. Carry these cases into installed #326 acceptance.
[Queued Drive stream fixture](../service/mcpauthsvc/e2e/delegated_queued_drive_stream_test.go).

## Retained S3 file transfers

Delegated S3 requests use the saved bucket and prefix, with one attempt per
request and redirects disabled. A source must return the entire object. Core
checks authority again before sealing the retained file.

A multipart sink requires a bucket name. It refuses access point identifiers
before initiating an upload. The sink verifies the bucket and key returned
with the new upload ID before sending parts. The transport checks authority
before each part, completion and abort. Core verifies the retained size and
digest before sending completion.
It confirms publication only when the completion reply matches the same bucket
and key and supplies an ETag. If completion may have arrived without a matching
reply, Core leaves the write unresolved and suppresses automatic retry.

Cleanup of incomplete parts uses the verified upload ID and requires current
authority. Core sends no abort after an unconfirmed completion. A recovery
attempt for an existing claim can only compare the saved object and confirm
matching bytes and metadata.
[S3 multipart completion](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html),
[S3 retained-file transport](../connector/s3/client/stream.go).

The restricted executor fixture covers manual runs and retained replay. It
checks incomplete source reads, refusal of a different bucket, revocation
between requests, authorized cleanup, a lost completion reply, and matching or
mismatched readback. The transport fixture also checks a two-part upload and
an error in an HTTP 200 completion response. Carry these cases into installed
#326 acceptance.
[Queued fixture](../service/mcpauthsvc/e2e/delegated_queued_s3_stream_test.go),
[Transport fixture](../connector/s3/client/guarded_stream_test.go).

## Google Docs and Slides writes

Delegated sinks create blank files in a verified Drive folder. Core resolves
the Drive `root` alias to a concrete folder ID before creating a file. The
response must identify a new file of the requested type and name in that folder.

A text update uses the saved document or presentation ID and sends one literal,
case-sensitive replacement to the corresponding Google API. Core confirms the
write only when the reply identifies that file and acknowledges the replacement.
Zero matches is a valid result. The executor checks current authority before
the write and again before confirmation. A lost or mismatched reply leaves the
write unresolved and suppresses automatic retry.
[Drive create](https://developers.google.com/workspace/drive/api/reference/rest/v3/files/create),
[Docs batch update](https://developers.google.com/workspace/docs/api/reference/rest/v1/documents/batchUpdate),
[Slides batch update](https://developers.google.com/workspace/slides/api/reference/rest/v1/presentations/batchUpdate).

The queued fixture covers both file types through manual runs and retained
webhook replay. It checks refusal after a changed connection or revoked
authority, provider rejection, and no second write after an uncertain reply.
Carry these cases into installed #326 acceptance.
[Queued Docs and Slides fixture](../service/mcpauthsvc/e2e/delegated_queued_workspace_native_test.go).

## BigQuery schema refresh

Core pins the saved project and credential revision. OAuth refresh preserves
the Google subject and granted scopes. A read-only source accepts
`bigquery.readonly` or an existing full grant. A write-enabled source needs
the full `bigquery` grant. A delegated client can prepare a write-mode review.
Only the [signed-in user](data-sources/BIGQUERY.md#enable-writes-on-an-existing-google-connection)
can confirm the change through Google. A service account can exchange a token
only at the official endpoint. A different URI in the credential file prevents dispatch.
The executor checks authority at token exchange and before each catalog call.
Dataset and table references must belong to the requested project and dataset.
Revocation, stale bindings and incomplete responses preserve the prior cache.

`TestDelegatedCoreOperations/isolated_BigQuery_schema_authority` exercises the
HTTP route, River job and restricted executor with synthetic OAuth and
BigQuery endpoints. It covers both credential kinds, account and project
changes, revocation between requests, foreign catalog references and an
incomplete response.

## BigQuery saved reads

Core admits a direct `SELECT` on one native table in the saved project.
Column selection, simple predicates, bound parameters, sorting and a row
limit are supported. Core qualifies the table name with the saved project
and verifies the provider's table identity and native storage before job
submission. The saved source and statement, OAuth subject or service account,
and credential revision stay bound through metadata, submission and polling.
The provider schema check is made before job submission. Google can change
table metadata independently between these requests.

`TestDelegatedCoreOperations/isolated_BigQuery_saved_query_authority` covers
allowed service-account and OAuth reads, same-account renewal, changes after
handoff, revocation between requests, unfinished-job polling and incomplete
responses. Writes, routines, foreign projects, views, external tables and
retained file transfers cannot reach job submission through this route.

## BigQuery queued pipeline reads

Delegated manual runs and retained webhook replay can run a direct `SELECT`
against one native table in the saved project. The queue binds the saved
configuration and credential revision. An OAuth credential stays bound to its
Google subject and required scopes, including after renewal. A service-account
credential exchanges tokens only at Google's official endpoint.

The executor checks authority before table metadata, job submission, polling
and each result page. It uses the project, location and job ID from the
verified job reference. Successful pages must agree on the total row count.
A partial or repeated page produces no result. A pipeline can receive rows
or retain a JSON file. A failed export stops reading and leaves no usable
file. The query carries the remaining job timeout and any configured billing
cap. These reads skip `jobs.cancel` even with a legacy full grant. Google may
continue the job and charge for it. Revocation stops further provider calls.
[BigQuery job references](https://cloud.google.com/bigquery/docs/reference/rest/v2/JobReference),
[BigQuery result pages](https://cloud.google.com/bigquery/docs/reference/rest/v2/jobs/getQueryResults).

The restricted executor fixture checks both credential kinds, OAuth renewal,
subject changes, foreign jobs, incomplete pages, cleanup and revoked reads.
It also checks that only a complete file leaves a sealed manifest. Carry
these cases into installed #326 acceptance.
[Queued fixture](../service/mcpauthsvc/e2e/delegated_queued_bigquery_read_test.go).

## BigQuery append sinks

Delegated manual runs and retained webhook replay can dispatch `insert_rows`
as a sink. The destination must be write-enabled. For OAuth it must hold the
full BigQuery permission, including after renewal and at dispatch.
The destination uses the bound data source's project and the saved
operation's table and dataset. If the operation omits the dataset, it uses the
saved source default. Core checks the saved configuration and credential
revision, and rechecks authority before OAuth renewal, identity verification
and append dispatch. Delegated append writes outside a sink and SQL jobs in a
BigQuery sink stop before provider dispatch.

A confirmed append closes the effect claim while authority is current. If
authority changes before the acknowledgement can be returned, Core cancels
the run and records the unresolved sink outcome without publishing results. A
response that explicitly rejects every row keeps the existing failure
classification. Partial success or an interrupted acknowledgement keeps the
claim unresolved, marks the write outcome uncertain and disables automatic
retry. BigQuery's optional row IDs provide best-effort deduplication.
[BigQuery streaming insert outcomes](https://docs.cloud.google.com/bigquery/docs/troubleshoot-storage-api#troubleshoot_streaming_inserts).

The synthetic provider records accepted rows separately from its HTTP reply.
The fixture checks the exact project, dataset, table, credential and submitted
rows. It also checks changed configuration or credentials after handoff,
revocation during renewal or after append, successful same-account renewal,
full rejection, partial success and lost acknowledgement. Manual redelivery
and retained replay send no second append after an uncertain outcome. A SQL
sink targeting the saved dataset is refused in a manual run and in retained
replay. Only the source query reaches the synthetic provider and the sink
credential is never renewed. Repeat these cases in installed #326 acceptance.
[Delegated append fixture](../service/mcpauthsvc/e2e/delegated_queued_bigquery_append_test.go),
[append acknowledgement handling](../connector/bigquery/client/insert_outcome.go).

The broker also keeps the append outcome uncertain when it loses contact
after execution may have started, the executor records ambiguity, or the
stored acknowledgement cannot be decoded. Cancellation before the worker
starts still reports cancellation. The broker test exercises the same
request kind with a read and an append.
[Broker fixture](../service/executionbroker/broker_test.go).

## MongoDB schema refresh

Core pins the saved host, port, database, authentication database and static
credential revision. The executor opens a direct connection to the saved host
and rechecks authority before sockets open and before the driver sends bytes.
The checks cover authentication, metadata, sampling, cursor pagination and
driver cleanup. MongoDB TLS retains hostname and certificate validation.
Certificate status requests use the same authority check and public egress
policy. Schema sampling selects ordinary collections. The executor passes each
catalog UUID to both the count and sample commands. MongoDB refuses a command
if the listed name now points to a different collection.

`TestDelegatedCoreOperations/isolated_MongoDB_schema_authority` uses the real
Core route and restricted executor, a disposable MongoDB instance, and a
loopback fixture that can withhold or change replies. It covers both principal
types, revocation during authentication and before cursor polling, changed
bindings, foreign cursor namespaces, and incomplete or truncated responses.
It also verifies that a missing UUID blocks dispatch and that replacing a
collection before counting or sampling preserves the prior cache. The wire
fixture uses the explicit plaintext test policy. The connector transport test
separately verifies that an untrusted TLS certificate prevents database traffic.

## MongoDB saved reads

Core admits `find`, `count_documents` and bounded `aggregate` for a single
ordinary collection in the saved database. Filters use scalar values or
simple comparisons. A find can select fields, sort by one field and limit
rows. Aggregation supports `$match`, `$project`, `$sort`, `$group`, `$unwind`,
`$skip`, `$limit` and `$count`, with simple field references and accumulators.
The executor checks resolved parameter values before reading the collection. It
looks up the selected name and passes its expected UUID to the provider command. A provider
that changes the collection behind that name refuses the read. The driver
checks authority before provider requests and binds each cursor to the
expected database and collection. Denied and partial reads leave query history
unchanged. The connection needs permission to list collections and read the
selected collection. [MongoDB collection metadata](https://www.mongodb.com/docs/manual/reference/command/listcollections/)

`TestDelegatedCoreOperations/isolated_MongoDB_saved_query_authority` covers
allowed user find, machine count and single-collection aggregation. It covers
a provider-side replacement with a view before find and count, changes after
executor handoff, revocation after metadata and results, foreign cursors and
truncated provider replies. Direct execution exercises an
allowed find and refusal after metadata when the request grant is revoked.
Writes, cross-collection stages and internal collections stop before handoff.
A view or missing collection UUID stops before the provider executes a read.

## MongoDB queued pipeline reads

Delegated manual runs and retained webhook replay can run the same bounded
`find`, `count_documents` and single-collection `aggregate` operations. Core
checks the operation and literal collection before releasing the credential.
The executor checks the saved configuration and credential revision and binds
the session to reads on the selected collection. The lookup and data command
use the saved database, and the data command uses the collection UUID.

The driver checks current authority before fetching or closing a cursor. It
binds both commands to the cursor ID and namespace returned by the provider.
A different namespace, an unexpected nonzero cursor ID, or an incomplete
batch discards the result. If local result limits interrupt a read, cleanup
can close the bound cursor while authority remains current.
[MongoDB cursor fetch](https://www.mongodb.com/docs/manual/reference/command/getmore/),
[MongoDB cursor cleanup](https://www.mongodb.com/docs/manual/reference/command/killcursors/).

The restricted executor fixture uses disposable MongoDB 8.2.12 and verifies
both queue entry points. It checks refusal before credential release, changed
source bindings, replacement of an ordinary collection, cursor identity and
revocation before fetch or cleanup. Carry these checks into installed #326
acceptance on the target MongoDB version.
[Queued fixture](../service/mcpauthsvc/e2e/delegated_queued_mongo_read_test.go),
[MongoDB transport](../connector/mongo/provider_authority.go).

## MongoDB mutation sinks

Delegated sinks admit `insert_one`, `insert_many`, `update_one`, `update_many`,
`delete_one` and `delete_many` on a literal collection in the saved database.
Use update operators such as `$set` for updates.
Core verifies the source configuration and static credential revision, looks
up the ordinary collection and sends its UUID with each mutation. A missing
collection, view or replacement cannot receive the write. The guarded
connection disables driver retries and checks current authority before each
write, including subsequent insert batches. Writes request majority
acknowledgement. The credential needs permission to list collections and
perform the selected mutation. [MongoDB insert acknowledgements](https://www.mongodb.com/docs/manual/reference/method/db.collection.insertmany/).

A confirmed mutation closes the effect claim while authority is current. A
fully rejected ordered insert retains an ordinary provider failure. A partial
write, write concern error or lost acknowledgement keeps the effect claim
unresolved and suppresses automatic retries. If authority expires after a
write, Core leaves the claim unresolved. Mutation commands in source steps
stop before dispatch.

The disposable MongoDB 8.2.12 fixture verifies all six commands. Manual runs and
retained webhook replay cover independent document counts, partial inserts,
lost acknowledgements, collection replacement, changes after handoff and
revocation after metadata or after a write. Redelivery after an uncertain
outcome sends no second write. If authority expires, the check fails, or the
request is canceled after MongoDB acknowledges the first batch, the second
batch never reaches MongoDB. Core keeps the claim unresolved when cancellation
interrupts an acknowledgement or prevents a final check after a write. Repeat
these checks in installed #326 acceptance against the target MongoDB version.
[Mutation commands](../connector/mongo/e2e/delegated_mutation_test.go),
[queued mutation fixture](../service/mcpauthsvc/e2e/delegated_queued_mongo_mutation_test.go),
[write acknowledgement handling](../connector/mongo/delegated_mutation.go).

## Snowflake schema refresh

Core pins the saved account, database, schema, role, warehouse and credential
revision to the import attempt. The executor opens a password or customer
workload identity session against the saved public `snowflakecomputing.com`
account. It checks the session returned at login, binds the database and
schema in the catalog statement, and checks the query ID before polling.
A catalog must fit in a complete inline JSON rowset. An unexpected database,
schema, poll destination, redirect or external result chunk fails the import.
[Snowflake identifier binding](https://docs.snowflake.com/en/sql-reference/identifier-literal).

Set `SNOWFLAKE_DISABLE_PLATFORM_DETECTION=true` in the process that runs the
Snowflake connector before the driver first starts. The pinned driver runs
platform metadata probes outside its configured transport. The delegated
transport checks current authority on requests and socket writes, including
when the driver detaches renewal, cancellation or cleanup. It verifies the
account hostname and TLS chain and requires fresh, signed OCSP status from
Snowflake's public certificate status cache for each certificate below the trust
anchor. The cache request carries no provider credentials. This path fails if
the public cache cannot provide a verifiable status. Native Snowflake
connections continue to use the driver's default transport.
[Pinned driver transport](https://github.com/snowflakedb/gosnowflake/blob/v2.2.0/transport.go),
[Snowflake certificate status configuration](https://docs.snowflake.com/en/user-guide/ocsp).

`TestDelegatedCoreOperations/isolated_Snowflake_schema_authority` exercises
the Core route, dedicated queue and restricted executor with a synthetic
catalog. It covers both principal types, changed connection settings and
credential revision, expired access before claim and between requests, and
preservation of the prior cache after an incomplete read.
[Isolated schema fixture](../service/mcpauthsvc/e2e/delegated_snowflake_schema_test.go).

`TestDelegatedSchemaGuardsDriverRequestsAndCertificateStatus` runs the real Go
driver against synthetic TLS and certificate status servers. It covers password
and workload-identity login, polling, session renewal and detached query aborts.
It covers revocation before each follow-up, revoked certificates, a substituted
session database or query ID, a loopback redirect, external result chunks and
incomplete inline rows.
The separate Workload API fixture covers revocation before token issuance,
after issuance and after trust bundle retrieval. Repeat the catalog flow and
certificate status checks against the installed #326 candidate in its target
network.
[Driver fixture](../connector/sql/snowflake/client/schema_transport_test.go),
[Workload API fixture](../pkg/snowflakewif/workload_test.go).

## Snowflake saved reads

Core admits an inline `SELECT` from one table in the saved database and schema.
Snowflake resolves unquoted SQL identifiers in uppercase. Use quoted SQL
identifiers when the saved database or schema has case-sensitive names.
The statement can project columns, filter with scalar values or named
parameters, order rows and set a limit. The isolated claim pins the saved
statement and revision, connection configuration and static credential
revision. Using the saved role, the executor consults `INFORMATION_SCHEMA.TABLES`
and requests a typed `TABLE` reference with `SELECT` access for the current
session. The table must qualify as an ordinary base table. Core binds the
reference and saved query parameters to the read on the same connection.
[Snowflake table metadata](https://docs.snowflake.com/en/sql-reference/info-schema/tables),
[Snowflake reference creation](https://docs.snowflake.com/en/sql-reference/functions/system_reference).

Saved reads use the public-account transport and certificate checks described
above. Core rechecks authority before reference lookup, query submission and
each follow-up. A failed, revoked or incomplete read returns no rows and
creates no successful execution history. `TestDelegatedCoreOperations/isolated_Snowflake_saved_query_authority`
exercises the route and restricted executor with synthetic results. It covers
allowed users and machines, direct execution, changed statements, configuration
and credential revisions, revocation and incomplete responses. The real-driver
fixture checks the reference request, parameter bindings and polling over
synthetic TLS.
[Isolated and direct fixture](../service/mcpauthsvc/e2e/delegated_snowflake_saved_query_test.go),
[Driver fixture](../connector/sql/snowflake/client/delegated_read_test.go).

## Snowflake queued pipeline reads

Delegated manual runs and retained webhook replay can run the same single-table
`SELECT` as a pipeline source. Core checks the statement before releasing the
credential. The executor checks the current source, configuration and credential
revision before opening a session. The source step runs with read-only authority
even when the saved connection permits writes. It can return rows or seal a
retained JSON file from the complete inline rowset.

A source query outside the saved database and schema, a function invocation,
or a sink operation is refused before credential release. Each supported read
uses the saved role and the session table reference. A revoked or incomplete
read returns no rows and seals no retained file. The driver also refuses
external result chunks. [Snowflake session references](https://docs.snowflake.com/en/sql-reference/functions/system_reference).

The restricted executor fixture covers manual runs and retained replay,
including changed configuration or credential revision at claim, revocation
between calls, and incomplete rows and files. The fixture checks credential
release audit events and retained manifests. The separate driver fixture uses
synthetic TLS and verifies the reference binding, polling and response checks.
Carry these cases into installed #326 acceptance.
[Queued fixture](../service/mcpauthsvc/e2e/delegated_queued_snowflake_test.go),
[Driver fixture](../connector/sql/snowflake/client/delegated_read_test.go).

Snowflake references resolve by name. A same-name replacement can resolve under
the saved role if Snowflake authorizes it. Installed acceptance needs to confirm
the reference lookup and bound read against Snowflake. Check table type and
privileges across replacement and swaps, and the effects of provider-managed
policies. External result chunks, authored functions, joins and writes need
separate qualification.
[Snowflake reference identity](https://docs.snowflake.com/en/sql-reference/references#objects-identified-by-name).

## Buffered FTP sinks

Delegated pipeline reads and sinks use the saved FTP host, port, base path and
static credential revision. A sink writes the path authored in its saved step
under that base path. The guarded FTP connection checks authority before
control commands, passive connections and upload data. The passive connection
uses the control peer's address. The FTP server controls access to the
filesystem behind those paths. [FTP write path](../connector/ftp/connector.go),
[dispatch guard](../connector/ftp/operation.go).

A confirmed `STOR` and current authority close the write claim. A definite
initial rejection reports a provider failure. A partial upload or missing
preliminary or final reply after dispatch leaves the claim unresolved and
suppresses automatic retry. [FTP command and reply specification](https://datatracker.ietf.org/doc/html/rfc959#section-4).

The queued fixture covers manual runs and retained webhook replay with
independent checks of the stored bytes. It covers revoked access before the
passive dial, before sending upload bytes and after the store. It checks
changed base path and credential revision after handoff and source write
refusal before credential release. Redelivery after an
uncertain upload sends no second write. An explicit FTPS fixture with a trusted
certificate checks acknowledgement handling over encrypted control and data
channels. Carry both fixtures into #326 acceptance.
[Queued fixture](../service/mcpauthsvc/e2e/delegated_queued_ftp_sink_test.go),
[FTPS fixture](../connector/ftp/guarded_write_test.go).

## Streamed FTP transfers

An incomplete or revoked download leaves no sealed file. The isolated executor
checks authority after the final FTP reply and before returning the bytes to
the retained-file store. An upload verifies the retained input's size and
digest, stages it under a temporary name in the destination directory, then
renames it to the path authored in the saved step. The connection checks
authority for both rename commands.

If staging fails, Core checks authority before reconnecting and deleting the
exact temporary name. A confirmed deletion after a rejected write reports a
failed transfer. An unconfirmed deletion or rename keeps the write claim
unresolved and suppresses automatic retry. Core leaves the temporary name
alone when the rename may have completed. An authority loss after the rename
leaves the claim unresolved even when FTP acknowledged the rename.

The manual-run and retained replay fixtures use the restricted executor and
its claim-scoped retained-file functions. They check the bytes staged and
published, confirm that incomplete or revoked downloads leave no retained
file, and cover a rejected rename, failed cleanup, lost rename reply and
revocation before the rename or cleanup. Redelivery after an uncertain
outcome sends no second write. Carry these checks into installed #326
acceptance over explicit FTPS with the matching executor grants.
[Queued fixture](../service/mcpauthsvc/e2e/delegated_queued_ftp_sink_test.go),
[streaming write path](../connector/ftp/stream.go).

## Native FTP artifact handoff

`TestArtifactHandoffRetryUsesPinnedReceiptThroughCompletionLifecycle` verifies
that a valid compiled artifact producer rejects delegated user and machine
attempts before recording a run or enqueuing a worker job. The fixture injects
the verified principal at service admission. `TestFTPArtifactHandoff` exercises
the native publish and bound read through both executor dispatch modes and
proves that changed bindings or a closed activation block the read.

## Remaining provider effects

Use the allow and refusal cases below in #326. Supporting a currently refused
operation requires its own provider scope and outcome checks.

| Effect | Existing boundary and evidence needed |
|---|---|
| GitHub draft proposal publication | [PR #334](https://github.com/Braidplane/braidplane-core/pull/334) qualified the installation token, exact repository, scoped dispatch and unconfirmed write. Carry its fixture into installed acceptance. |
| GitLab draft and creation writes | Carry the locally verified cases into installed acceptance with matching control and executor processes. [Isolated claim](../postgres/migrations/000023_delegated_proposal_and_proof.up.sql), [fixture](../service/mcpauthsvc/e2e/delegated_gitlab_publication_test.go). |
| Schema refresh beyond HTTP, PostgreSQL, MySQL, HubSpot, Stripe, S3, FTP, plain Git HTTPS and SSH, managed GitHub, managed GitLab OAuth, selected-file Google Workspace, BigQuery, MongoDB and public Snowflake inline catalogs | Snowflake external result chunks and other network layouts need separate acceptance. Carry the local raw-URL GitHub and GitLab refusal cases into installed acceptance. [Schema admission](../service/datasourcessvc/schema_provider_authority.go). |
| Saved queries beyond read-only HTTP, MySQL, PostgreSQL, HubSpot, Stripe, S3, FTP, plain Git HTTPS and SSH, managed GitHub, managed GitLab OAuth, selected-file Google Workspace, direct BigQuery and Snowflake table reads, and bounded MongoDB single-collection reads | Qualify additional Snowflake statement types and result chunk downloads, MongoDB aggregations and BigQuery statements with additional provider effects. Saved writes need confirmed outcomes or recovery from an uncertain write before admission. [Saved-query admission](../service/queriessvc/delegated_execution.go). |
| Queued pipeline sources | HTTP, read-only MySQL and PostgreSQL, FTP CSV and streamed file reads, Generic Git HTTPS and SSH CSV and streamed file reads, managed GitHub, managed GitLab, Google Sheets worksheets, streamed Drive and S3 reads, single-table BigQuery and Snowflake reads, and bounded MongoDB collection reads have isolated manual-run and retained replay coverage. The shared claim checks the saved source at entry. Qualify the remaining adapters and operations, including connection establishment, provider pagination, cursor fetches and file discovery. [Connector handoff](../service/executionbroker/pipeline_connector.go). |
| Queued pipeline destinations | Carry the local PostgreSQL, MySQL, BigQuery append, MongoDB mutation, FTP buffered and streamed writes, Generic Git HTTPS and SSH CSV and streamed file writes, HTTP record, S3 buffered and multipart writes, HubSpot, Sheets, Drive, Docs and Slides write cases into installed acceptance. PostgreSQL and MySQL outcome evidence covers the statements named in the sink sections above. [Sink runtime](../service/pipelineruntime/sink_runtime.go). |
| Snowflake sinks and BigQuery SQL sinks | Manual runs and retained replay refuse both before releasing the sink credential or starting a sink provider call. Repeat the refusal cases on the installed candidate. [Snowflake fixture](../service/mcpauthsvc/e2e/delegated_queued_snowflake_test.go), [BigQuery fixture](../service/mcpauthsvc/e2e/delegated_queued_bigquery_append_test.go), [service admission](../service/queriessvc/service.go). |

## Legacy GitHub and GitLab sources

`TestDelegatedCoreOperations/legacy_managed_Git_source_authority` covers
stored GitHub and GitLab rows with a raw HTTPS URL and static credential.
A native API key refreshes schema and reads a saved query using the stored
credential against the exact synthetic repository. Delegated users and
machines have the underlying permissions and receive a refusal for both
operations. The fixture checks that the provider request count, schema cache,
job count, query history and credential release audit stay the same.

`TestDelegatedCoreOperations/isolated_GitLab_file_provider_authority/legacy_raw_url_with_oauth`
also checks that a stored GitLab OAuth grant requires a managed project binding.
Both principals receive a refusal before a refresh job or credential release.
The legacy source cases passed locally on Linux ARM64 with synthetic Git
endpoints and disposable PostgreSQL. Carry them into installed #326 acceptance.
The public setup guides direct manual authentication through Generic Git.
[Legacy static credential fixture](../service/mcpauthsvc/e2e/delegated_legacy_git_test.go),
[GitLab OAuth fixture](../service/mcpauthsvc/e2e/delegated_gitlab_file_read_test.go),
[Native Git resolution](../service/datasourcessvc/service.go),
[GitHub setup](../docs-public/connectors/github.md),
[GitLab setup](../docs-public/connectors/gitlab.md).

## Runtime adapter checks still needed

Distribution-registered connector reads require native execution authority.
Core refuses a delegated queued read before resolving its saved credential.
The registry also refuses guarded adapter construction and execution on a
previously opened adapter. Qualify provider calls and cleanup before adding a
registration to the delegated scope.
`TestRegisteredConnectorValidatesAndSanitizesAtDispatch` verifies that guarded
calls never reach the adapter and that a native read still works.
[Connector registry](../connector/registration.go).

The Google Workspace SDK transport checks current authority before dispatch.
Workspace Proof metadata reads use the ordered, exact routes of the
[Proof observation transport](../service/proofevidencesvc/transport.go).
[Drive write methods](../pkg/googleworkspace/client.go),
[resumable upload](../pkg/googleworkspace/stream.go),
[Docs and Slides writes](../pkg/googleworkspace/native.go).

BigQuery's runtime transport checks authority before a service-account token
exchange and each REST SDK request. Synthetic tests cover denial before the
exchange, between exchange and API dispatch, and before fetching another
result page. A guarded partial HTTP response returns no rows. The bounded
query client now polls unfinished jobs using the project, job ID and location
from the admitted request and provider response. It returns no rows before
job completion. [Read-only file exports](#bigquery-queued-pipeline-reads)
use a best-effort job deadline. Statements that reference routines or
external data still need qualification.

The MongoDB transport checks driver commands at the socket even when topology
monitoring or pooled connections start with background contexts. The
selected-collection Proof observer requires a complete initial batch.
[MongoDB transport](../connector/mongo/provider_authority.go),
[Proof observer](../connector/mongo/observation.go).

Snowflake's provider-supplied result chunk URLs and explicit cloud-storage
transfers still need separate acceptance. The queued retained-file path
serializes the bounded inline response inside Core.
[Snowflake client](../connector/sql/snowflake/client/client.go).

Project deletion can queue cleanup of tracked files from a saved writable Git
remote with static credentials, a saved GitHub App repository, or a saved
GitLab repository attached to the organization connection. The isolated
worker checks the original grant or machine registration, project delete and
source read permissions, the current source and credential revision, and the
retained commit for every requested file before a guarded branch update.
Project pipeline directories and saved files are relative to the repository
root. The Git connector's base path applies to connector file access.

A GitHub App token grants contents write for one active installation
repository. GitLab requires a verified connection to the saved instance,
the same account, and the `api` and `write_repository` scopes. An expired
GitLab grant can be renewed through the same verified connection while the
originating grant and both permissions remain valid. The isolated executor
requires the bound token revision and expiry to match that connection before
provider calls. A verified renewal records the replacement credential and
source revisions before the repository lookup, so a later attempt can resume
after a transient lookup failure.

The worker reserves the exact attempt before either managed credential is
prepared. A later attempt can prepare credentials only if the previous
attempt never reached isolated provider authorization. Stored connection tests,
interactive provider setup and callback flows, and credential administration
retain their native or protocol authority. Signed ingress, schedules and
committed-event fan-out use receiver or system authority.

A failed or unacknowledged push can leave files in the remote repository.
Inspect the branch before removing any remaining files through Git.

## Upgrade

If delegated operations are enabled, stop admitting them before the upgrade.
Use the old release to drain queued delegated schema refreshes, Proof
publications and connector requests, including running BigQuery jobs. Wait for
running attempts to finish before applying migrations. After restarting both
roles, request fresh attempts for any work you canceled during the drain.
Managed GitLab cleanup uses worker queues and a claim API that older workers
cannot consume. Apply migrations and refresh executor grants before restarting
workers and admitting new GitLab cleanup jobs.

Apply migrations 22 through 24 and reapply the installed executor grants before
starting the matching control and executor processes. The delegated schema
queue changes so older workers cannot claim newly pinned requests. A pending
schema job from the previous delegated queue needs a fresh refresh request
after a matching worker retires the old attempt. New saved-query operations
require an OAuth grant whose scope includes the operation. Delegation stays
disabled by default pending #326.

The migration manifest contains the version and digest for the full embedded
catalog. `bash scripts/go-toolchain.sh run ./cmd/migrate catalog` reports both
values. `TestCatalogReportsEmbeddedIdentityWithoutConfig` checks the manifest
against that catalog.

All delegated schema refreshes share the versioned schema queue. The job
payload pins the provider, saved configuration and credential revision. The
worker and isolated executor still enforce the provider's own scope checks.
Native schema refreshes use the native queue. The legacy delegated queue can
retire older attempts without contacting a provider.

Schema and saved-query execution retain their scoped executor request kinds.
Migration 24 binds queued GitHub and GitLab file reads and BigQuery reads and
appends to their dedicated request kinds. Earlier generic connector requests
for those providers are refused after the upgrade. Migration 75 checks the
BigQuery grant against the saved source mode for schema, query and pipeline
claims. Apply it before enabling read-only OAuth grants on matching API,
worker and executor builds. Disable Snowflake platform
probes in the connector-capable process as described in
[Snowflake schema refresh](#snowflake-schema-refresh).

Deploy matching alert producers and workers together. The old delegated
alert queue is retired by updated workers. Request a fresh test if an older
job was still pending.

Draft refresh uses a new delegated queue and a separate isolated request
kind. Update both workers before admitting requests. Request a fresh refresh
after a matching worker retires an older pending job.

GitLab proposal publication uses its own control queue and isolated request
kinds. Update both workers before saving an existing GitLab project binding
for publication. Use a connection authorized for Git and merge-request writes.

Observed Proof publication uses a new delegated queue. Apply migration 23
and upgrade producers and workers together. Compile the observed receipt again
after a matching worker retires an older pending publication job.

Delegated GitHub creation uses a separate queue and isolated execution kind.
Apply migration 23 and start matching workers before admitting requests.
Retry the creation after a matching control worker retires a legacy job.

Delegated plain Git drafts and creations use a separate queue and isolated
execution kinds. Apply migration 23 and start matching workers before
admitting new jobs. Request publication again after a matching control worker
retires a legacy job.

Delegated manual runs and retained webhook replays use new queues and scoped
isolated requests. Apply migration 24, reapply the executor grants and start
matching workers. Updated workers refuse older queued provider attempts and
can still finalize terminal webhook runs. Submit a fresh manual run after
an older queued attempt is refused.
