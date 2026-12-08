# Core authorization matrix

The [REST operation matrix](https://github.com/Braidplane/braidplane-core/blob/main/service/authorization/operations.csv) lists the method, route, accepted principals, OPA resource and action, and target selectors for each public OpenAPI operation. The [browser action matrix](https://github.com/Braidplane/braidplane-core/blob/main/frontend/authorization_matrix.csv) lists Community UI routes, browser identity requirements, backend operation IDs and local actions. Both files ship with the corresponding source revision. Core rejects an unrecognized REST operation before its handler runs. Community frontend registration requires a classification for every new route.

## Reading a decision

| Scope | Enforcement |
| --- | --- |
| Public authentication | Registration, login, MFA, verification and password recovery apply their own challenge, state or token checks. |
| Before tenant selection | A verified user can create an organization or list their own memberships. |
| Self service | Profile access uses the authenticated user's identity. Password changes and account deletion require a session. Changing MFA settings also requires authentication within the past five minutes. Personal token management requires a session or a management-enabled PAT, and permanent deletion requires a session. Only a session may set a personal token’s management capability. Invitation acceptance and decline verify the recipient in the membership service. |
| Tenant collection | A collection request authorizes against its parent. An individual grant allows direct access to that object. Listing a whole collection requires the corresponding parent grant. |
| Tenant object | Core resolves identifiers against persisted tenant, project, environment and parent relationships. Resource grants follow the stable object identity. Pipeline versions inherit from the logical pipeline. |
| Permission discovery | The service evaluates the caller's own tenant permissions. A delegated grant sees only permissions usable by its approved operations on the selected scope. Each operation still authorizes its own execution and conditional targets. |
| Credential and role administration | The shared authorization service checks allowed credential sources and OPA checks assignment authority. A machine key performing key management needs the key-management capability. PATs cannot administer machine keys. |
| Global administration | Core's global user administration policy requires a super administrator. The six instance inventory routes require a PAT held by a current super administrator. An organization slug in the inventory URL selects data inside that global authority. Tenant delegation grants cover organization routes and cannot authorize instance inventory. |
| Signed pipeline ingress | The receiver verifies the signature. Dispatch uses the configured trigger, deployment and recorded delivery state. |

The permissions column includes checks that depend on the request. For example, listing archived roles requires restore permission, optional readiness data requires reads of the relevant metadata, and enabling a completion execution grant checks the upstream pipeline, trigger and downstream deployment. A failed optional check can omit a section. Operations that need a user principal reject machine keys even when the key has the listed permission.

To inspect a decision, call `GET /organizations/{slug}/authorization/permissions` with the target and any required parent selectors. Omitting the target reports the permissions held organization-wide. An explicit target narrows the result to operations mapped to that resource or collection. Core returns permission pairs that OPA grants on the selected target and that at least one mapped operation accepts from the authenticated credential type. For example, a PAT receives no API key management permissions. A machine key also needs the stored management capability and can manage only keys assigned to its own active role. The role recorded by authentication must still match the database. When creating a child key, the handler enforces that same role and rejects attempts to set a management capability. A machine caller also cannot change this setting on an existing key. A permission pair can apply to more than one operation. Each operation enforces its own source restrictions, additional target checks, request validation, write admission and provider state.

Trusted adapters start an action with `authorization.WithDecisionScope`, pass that context to the policy check and the protected service operation, and select a registered operation ID and use the source established by authentication when calling `authorization.Service.Can`. The selectors column lists the target kinds accepted for each permission. The `binding.` prefix requires a project-owned data source reference or binding. A named suffix such as `@new_parent` applies only to that secondary check. The service verifies the operation, principal, permission and target kind before applying the current bindings. New Core operations require a matrix entry. Distribution code can use `RequestAuthorization.Can` for the mapped global user administration checks. Core authorization accepts registered operations with a `model.Resource` permission family. A distribution owns the authorization checks for its private resources. Queued proposal publication uses registered worker operations and rechecks the initiating member. The browser obtains permissions from this API and sends data reads and mutations through the corresponding protected REST operations.

Project pipeline definitions, drafts and versions use the logical pipeline target. Deployment and execution select the project and environment explicitly. Reads of a saved operation use its data source and query identity. Managing a reference or environment binding uses the owning pipeline or binding. Attaching a shared data source also requires permission to read the selected source. A persistent reference grants no access to the shared source's credentials or queries.

Listing a project's drift and impact reports without a pipeline filter requires `pipelines:read` at the project. When the caller supplies `pipeline_slug`, Core resolves the pipeline in that project and uses its `pipelines:read` decision. The same slug restricts the repository query. An unresolved pipeline returns HTTP 403. Detail requests use the stored report. Both list and detail require organization-wide `datasources:read`. Delegated responses include status, severity and timing. They omit the diagnostic summary and the before-and-after values and impact messages.

## Account-only MCP access

Choose **Use account-only access** during browser consent to let the client
read your profile, list your current organization memberships and see pending
invitations sent to your verified email. Accessing resources inside a workspace
requires a separate workspace grant. Open **MCP connections** under account
security, choose **Account-only connections**, and disconnect the client to
revoke access.

## Delegated data source reads

Delegated users and organization machines can read a data source with
`datasources:read` on that source. Listing data sources requires the
permission at organization scope. Responses include public connection
settings and schema metadata. Core strips legacy credential fields, URL
credentials and query strings, and stored connection and import diagnostics.
The schema endpoint uses the same source permission and diagnostics filtering.
It reads the cache without connecting to the provider.

Refreshing the schema requires `datasources:update` on that source. Delegated
refresh supports HTTP, PostgreSQL, MySQL, HubSpot, Stripe, S3, FTP, managed GitHub,
managed GitLab OAuth, Google Workspace with selected-file access, BigQuery at
the official provider endpoints, MongoDB ordinary collections on the saved
server and database, Snowflake inline catalogs on the saved public account,
and Generic Git over HTTPS or SSH with a saved default branch.
Users need change consent, and
machines need the registered refresh scope. Core checks the original grant and
access credential before provider requests and before updating the cache. Start
a new refresh after authorization, connection settings or credentials change.
Delegated Stripe refresh builds its fixed catalog without renewing the Stripe
token or calling Stripe. The source must be active and read-only.

Reading a repository source's Proof configuration also requires
organization-wide `pipelines:read` because it includes assessment targets
across projects. Listing Proof configurations requires both permissions
organization-wide. These reads use saved configuration and connection status.

Compiling a receipt from retained observations requires delegated user change
consent, pipeline execute and read permissions in the selected project
environment, and organization-wide data-source read permission. The response
uses the delegated receipt projection. If check publication is enabled, Core
checks the original grant, access credential, permissions, retained receipt
and saved repository binding before each provider request. If the provider
response is lost during creation, a later attempt looks for the same check
or note before it can continue.

## Delegated GitLab proposal publication

Publishing or creating a GitLab proposal uses the organization OAuth
connection saved with the project repository. The connection needs `api` and
`write_repository`. Core checks the original grant and exact repository before
using the credential and before each Git operation or merge-request call. If
the branch exists after a failed or unconfirmed write, inspect it and its merge
request before retrying. An explicit retry looks for an existing merge request
on the same proposal branch.

## Delegated draft proposal refresh

Refreshing a draft proposal requires delegated user change consent and
`pipelines:update` on the pipeline. Core checks the original grant, access
credential and saved repository binding before reading the proposal from GitHub
or GitLab and before updating the draft. A changed connection or incomplete
provider response leaves the prior proposal state. Start a fresh refresh to
try again.

## Delegated saved query definitions

Listing saved definitions requires `queries:read` on the selected data source.
Listing archived definitions also requires `queries:restore` there. Reading
or updating one definition uses the selected query. Creating a definition
requires `queries:create` on its data source. User grants need change consent
to create or update. Archival and restoration require `queries:delete` and
`queries:restore` on the selected definition and change consent for a user.
Purge requires `queries:purge` on the selected archived query and change
consent for a user. Purge permanently deletes the definition and its execution
history and records the initiating actor in the security audit log.

Running a saved HTTP, MySQL, PostgreSQL, HubSpot, Stripe, S3, FTP, managed
GitHub, managed GitLab OAuth, selected-file Google Workspace, bounded BigQuery
or Snowflake read, MongoDB read, or Generic Git HTTPS or SSH read requires `queries:execute`
on that query and a grant that includes execution. A delegated user needs
change consent. Core checks the saved query, source settings and current
credential before provider requests and checks authority again before returning
the result.
HTTP reads return the upstream status and data from successful responses. SQL
reads return bounded rows. Generic Git requires a saved default branch.
SSH also requires an explicit user in the saved URL and a saved host key.
BigQuery delegation supports a direct `SELECT` from one native table in the
saved project, with simple filters, ordering and limits.
Snowflake delegation supports an inline `SELECT` from one ordinary table in
the saved database and schema, with simple filters, ordering and limits.
MongoDB delegation supports `find`, `count_documents` and bounded `aggregate`
on an ordinary collection in the saved database. Finds support scalar
filters, field selection, a single sort field and a limit. Aggregations can
filter, group or reshape data from the selected collection.
Permanent deletion requires native authority.
The execution summary requires organization-wide `queries:read` and returns
the identity and time of the latest successful execution on an active query.
Reading retained execution data requires `queries:read` on the saved query
for a list, or on the exact execution for a detail request. Delegated results
include returned data for successful executions. Failed executions expose
status and result metadata. Responses omit provider error details, headers,
opaque provider cursors and storage paths. HTTP response bodies are included
for successful 2xx responses.

## Delegated environment catalog reads

Delegated users and organization machines can view an environment with
`environments:read` on that environment. Listing enabled environments in a
project requires the permission on that project. Listing the organization
catalog requires organization-wide `environments:read`. The three operations
are included in new read-only user approvals and machine client registrations.
Existing grants retain their approved operations when refreshed.

Enabling an environment or changing its default assignment requires
`environments:update` on the project. Disabling an environment requires
`environments:delete` on the project environment association. User grants need
change consent. Protected environments require the same confirmation as native
requests.

Listing runtime variables or secret metadata requires `environments:read`
on the selected environment. Detail requests use the persisted variable or
secret. Comparing runtime variable values requires the permission at
organization scope. Secret reads return keys, descriptions and timestamps.

Changing a non-secret runtime variable uses the stored value or definition
when it already exists. Creating a value requires `environments:update` on its
environment. Creating a definition requires that permission organization-wide.
Deleting a value or definition requires `environments:delete` on the selected
object. User grants need change consent, and native protected-environment
confirmations still apply.

## Delegated organization administration reads

Delegated users and organization machines need organization-wide
`organizations:read` to view retention settings and maintenance history.
Listing members, including their email addresses, requires organization-wide
`members:read`. The permission catalog, role lists and grant lists require
organization-wide `roles:read`. Reading one role uses the selected role. Listing
archived roles additionally requires organization-wide `roles:restore`.

## Delegated catalog changes

Renaming the organization, creating a project, and creating an environment
require their respective organization-wide `organizations:update`,
`projects:create`, and `environments:create` permissions. A new project uses
the same default environment assignment as a native request. User grants need
change consent. Machine grants need the registered operation scope. Audit
events record the initiating member or organization key.

Updating environment metadata requires `environments:update` on the selected
environment. Delegated callers must preserve its protection flag. A protected
environment still requires confirmation. Updating retention settings requires
organization-wide `organizations:update` and an audit record. The maintenance
schedule continues to run under system authority.

Repository setup status uses `projects:read` on the selected project, or on
the stored attempt when requested by name. Delegated responses omit
authorization links and remove credentials and query strings from repository
URLs. Provider setup and consent use separate authority.
Abandoning an unfinished attempt requires organization-wide
`organizations:update` and `projects:update` on both the project and the
selected attempt. Delegated users need change consent. Core requires
confirmation that existing provider resources will be preserved.

## Delegated pipeline catalog reads

Listing pipelines requires `pipelines:read` on the selected project. Listing
versions and reading a retained version's authored specification require
`pipelines:read` on the logical pipeline. Reading operational capabilities and
formatting a submitted specification use organization-wide `pipelines:read`.
Formatting operates on the submitted text and does not save it.

Reading the authored pipeline uses `pipelines:read` on that pipeline. A delegated
user can read their own draft with the same permission. Saving, discarding,
publishing or refreshing that draft requires `pipelines:update` and change
consent. Proposing a new pipeline requires `pipelines:create` on the project
and change consent. Each queued attempt and result write rechecks the
initiating grant, access credential and permission. Core omits stored
provider failure messages and strips credentials and query strings from proposal
links in delegated draft responses.

Listing deployments uses `pipelines:read` on the selected project environment.
Deployment detail and execution control use the pipeline in that environment.
Successful run recency requires a current deployment there.

Starting a run or backfill requires `pipelines:execute` on the deployment.
Delegated users need change consent, and delegated machines need the registered
execution scope. The original grant and access credential must remain valid for
each worker attempt and publication of run results or checkpoints.
For a delegated run that reads GitHub, Core uses contents-read access to the
saved repository and checks the App installation and repository selection before
Git requests. A changed installation or removed repository can cancel the read.
For GitLab, Core checks the saved instance, account and project before fetching
files. A changed binding or expired grant can cancel the read.

Deployment comparison and preview also require read access to the authored
pipeline. Preview checks the selected environment, runtime variables, logical
bindings, physical sources, saved operations, and compiled contract inputs.
A compiled operation must match the live saved definition. Delegated preview
omits retained resolution details. A retained resolution is eligible when its
bindings are unchanged. Any saved runtime input must have a retained identity
and a currently readable, matching revision. A retained specialization must
reproduce the same executable from the pinned template and saved inputs.
Scoped S3 plans also require the saved source to match the pinned scope. FTP
artifact plans require an enabled artifact capability and operator-qualified
storage. A delegated FTP rollback additionally requires the same retained
qualification. Use the native preview for other retained or provider-scoped
plans. A static Proof receipt with deployed-compatibility evidence must match
the current baseline before it can be linked to a reviewed flat deployment.
Reference expansion requires `environments:read` on every affected environment
and `datasources:read` on the reference, every binding, and every bound source. Deployment confirmation also requires
`datasources:update` on each reference being expanded. A reference bound in a
protected environment must be updated through the reference endpoint with
protected confirmation before deploying.
Obtain the preview digest with the deployment principal.

Delegated callers can pause execution with read and update authority on the
deployment target. Resuming held attempts uses the existing native authority.
Compiling a saved version requires change consent for a delegate acting for a
user and update authority on the authored pipeline. Compilation verifies the
selected stored inputs before saving a plan. Validation can return diagnostics
under read-only consent. Saving failed validation history or a contract impact
report requires the separate `recordPipelineValidation` scope and current
update authority on the relevant target.

Listing run status uses `pipelines:read` on the selected project environment.
Reading progress uses the retained run. These delegated responses contain
status and timing. They omit initiator details, request IDs and free-text
diagnostics.

Completion and connected-run reads require `pipelines:read` on each retained
attempt shown. Dispatch decisions also require `pipeline_triggers:read` on
the recorded trigger, and permission on the recorded downstream pipeline if
there is no child run. For an older trigger revision a delegated caller
needs permission on the trigger or a containing scope. Artifact evidence
also requires `datasources:read` on the recorded source. Core omits decisions
whose retained target cannot be verified.

Retry history also checks the recorded trigger, retry root and previous
attempt. Once the new run exists, Core includes an attempt only if the caller
can also read that run. Pending attempts can appear without a run slug.
Delegated retry responses omit provider error details and source event
identities.

Readiness requires `pipelines:read` on the selected project or pipeline,
`environments:read` on the project, and organization-wide `datasources:read`.
When an enabled binding selects a saved operation, Core also checks
`queries:read` on that operation. Readiness evaluates persisted configuration
without running connectors or returning runtime variable values.

Validation history requires `pipelines:read` on the project environment for a
list or on the retained validation for a detail request. Both require
organization-wide `datasources:read`. Delegated responses return the result
status and omit diagnostic details and links to impact reports.

Trigger lists use `pipeline_triggers:read` on the selected project environment.
Details use the stored trigger, and completion triggers also require read
authority on their upstream and downstream pipelines. A grant inherited
through the current pipeline covers deliveries from the current revision.
Reading older deliveries requires authority on the trigger or a containing
scope. Webhook delivery responses contain status metadata and digests.
Replaying a retained delivery requires `pipeline_triggers:update` on that
delivery and `pipelines:execute` on its deployed pipeline. Delegated users
need change consent, and delegated machines need the replay scope. Retry and
crash finalization use the original grant and access credential.
Schedule history requires permission on the trigger or a containing scope
for delegated callers. It includes occurrence and preflight status. Stored
diagnostic messages and source event identifiers are omitted.

## Delegated data source references and bindings

Listing references requires `datasources:read` on the project. Listing
bindings uses the selected project environment. Detail requests use the
stored reference or binding. Binding reads return routing metadata. Reading
the underlying shared data source still requires permission on that source.
Updating a binding also requires `datasources:read` on the selected source,
`datasources:update` on the binding or its creation scope, and any protected
environment confirmation. Delegated users need change consent for updates.
Creating a reference requires `datasources:create` on the logical pipeline.
Editing or deleting a reference uses the reference, and removing a binding
uses the binding. Protected references and bindings use the same confirmation
and removal rules as native requests.

## Delegated notifications and alert policies

Notifications and alert policies use their respective `notifications:read`
and `alert_policies:read` permissions. A list requires organization-wide
authority. A detail request uses the selected notification or policy.
Reading delivery status uses `notifications:read` on the selected notification,
or organization-wide for batch requests. Delegated delivery responses omit
provider diagnostics and the routing policy and destination identities.
Alert destination details use `alert_destinations:read` on the selected
destination. Listing destinations and notification connections requires that
permission organization-wide. Delegated destination reads return the
documented adapter fields. Connection reads return stored workspace and
channel metadata without opening the provider connection.

Creating an alert policy requires `alert_policies:create` on its organization,
project, or project environment. Updating requires `alert_policies:update` on
the selected policy and on the new parent when moving it. Both check
`alert_destinations:read` on every destination requested for the policy.

Deleting an alert policy or destination requires `alert_policies:delete` or
`alert_destinations:delete` on the selected object. Delegated users also
need change consent. Core removes the routing bindings, retains existing
notification records, and records the initiating actor in the security audit log.

Testing an enabled alert destination requires `alert_destinations:update` on
that destination. Delegated users need change consent, and delegated machines
need the test scope. Each send rechecks the grant and the saved destination.
Slack tests also check the saved connection credential revision. Request a
fresh test after reconnecting Slack. If a send cannot be confirmed, check
the destination before requesting another test. Test sends create no alert
delivery diagnostics.

Viewing the alert source catalog requires organization-wide
`alert_policies:read`. Delegated requests for event-derived source references
also require organization-wide `events:read`.
Acknowledging or resolving a notification requires `notifications:update` on
that notification. Delegated users also need change consent.

## Browser pipeline actions

The browser uses a session and the selected workspace. The sync page checks `pipelines:update` on the project even when opening the form. The recency page checks `pipelines:read` against the selected project, environment and deployment. Deployment review looks up the logical pipeline and the selected deployment target separately. The saved-query setup and proposal progress pages look up the selected project’s effective permissions.

The corresponding POST routes can apply a sync, change recency, compile or deploy a version, or create or retry a proposal. The REST operation matrix gives the permission and selector for each submission. The GET routes load evidence and forms.

## Browser-local actions

The browser matrix marks local actions with `local:`. These actions use the browser boundary below. Any backend calls listed on the same row also use their REST principal, OPA and target checks.

An organization OAuth grant authorizes mapped REST operations. Browser session,
workspace selection, Builder form processing and OAuth approval use their own
browser or client proofs. A REST operation listed on a browser row can be
called directly only with a principal allowed by the REST matrix.

| Browser action | Trusted scope |
| --- | --- |
| Root redirect and public authentication forms | Public presentation. Verification, recovery and sign-in submissions use the backend's token or challenge checks. |
| Logout | The current browser session cookie and applicable CSRF checks. |
| Workspace setup and organization switching | The current session and membership returned by `listOrganizations`. Setup can select the organization returned by an authorized `createOrganization`. Selection sets browser navigation state. Each tenant operation still resolves its own authority. |
| Builder import, export and mapping | The browser session and applicable CSRF checks for submitted content. When mapping uses a saved shape, `inspectODCSRevision` checks `projects:read` on its contract in the selected organization and project. Target validation uses `validatePipeline`. |
| Data source form and URI parsing | The browser session and applicable CSRF checks for form data. Saved sources and connection tests use their separately mapped REST operations. |

## Routes outside the OpenAPI document

| Route | Authority |
| --- | --- |
| GET /openapi.json, /healthz, /readyz | Public document, process health and readiness. |
| GET configured metrics path | Process metrics when the operator enables collection and exposes the listener. |
| POST /api/webhooks/github/pull-requests | GitHub delivery signature and event validation, with installation or proof-specific processing. |
| POST /api/webhooks/gitlab/merge-requests/:routeKey | Server-resolved binding and verified GitLab signing token. |
| GET /.well-known/oauth-authorization-server/oauth/mcp, /.well-known/oauth-protected-resource/api/mcp | Public metadata on a deployment that enables MCP OAuth. |
| GET and POST /oauth/mcp/authorize | The verified browser session and current account or selected workspace. Approval also requires session-bound CSRF proof and a pending request for the same scope. |
| POST /oauth/mcp/token and /oauth/mcp/revoke | The configured issuer and audience, verified client binding and the proof required for the token flow. Authorization codes require PKCE. |
| GET and POST /oauth/mcp/grants | The current user and account or workspace scope. Disconnect requires CSRF proof. |
| POST /oauth/mcp/organizations/:slug/api-keys/:api_key_slug/machine-clients | An organization member with recent authentication, CSRF proof and `api_keys:update` on the selected key. |
| DELETE /oauth/mcp/organizations/:slug/api-keys/:api_key_slug/machine-clients/:client_id | An organization member with CSRF proof and `api_keys:delete` on the key bound to the selected client. |

See [grant adoption and revocation](authorization-migration.md) for migration behavior, scope identifiers and administration.
