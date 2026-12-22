# Package Boundaries

This document defines the intended Go package dependency graph for the main
Braidplane application layers. The import restrictions below are enforced by `depguard` in `.golangci.yml`.
`task lint` and CI `task ci` also exercise compile-valid allowed/forbidden
fixtures with the pinned linter; a clean application lint alone is not proof
that selectors match.

## Core module and CLI

The product uses one `github.com/Braidplane/braidplane-core` Go module. The CLI
command lives under `cli/`; reusable pipeline contracts, connector metadata,
slugs and error helpers live in packages under `pkg/`. Consumers can import these
packages directly. Depguard prevents shared and backend packages from importing
the CLI implementation.

`pkg/model` holds pipeline contract types. `pkg/domain/model` holds backend domain types
and aliases the shared pipeline types. Pipeline validation tags are registered in
`pkg/structvalidate`; backend-specific tags remain in `pkg/validate`.

## Core composition and extension contracts

`backend` owns the shared service graph and API, worker and executor lifecycles.
The root command loads core configuration and supplies Community policy without
commercial caps. The required `DistributionFactory` supplies operation admission
and run adapters, repository preparation, and HTTP/command extensions. Missing
required policy fails closed. Core never imports a consumer distribution's
implementation, configuration or private API bindings.

`service/admissionsvc` defines the Community admission contract and checks that
the tenant exists. Distributions supply their own admission adapters and own
commercial entitlement storage, enforcement, diagnostics and presentation. Core
has no commercial plan policy, trial lifecycle or entitlement schema. Its runtime
packages still own technical execution budgets and connector limits.

The HTTP server owns protected request authorization and receives an explicit
member-admission policy. The execution broker owns the required operation-
admission interface; blocked connection tests preserve data-source health.
Runtime persistence adapters are explicit constructor inputs.

HTTP handlers translate authenticated principals and operation-specific target selectors into
`authorization.Service.Can` calls. Any trusted non-HTTP caller must use the same
contract. Only persistence can resolve the organization, logical resource, owning
project, environment and active bindings. Forwarding an authenticated request from
the frontend preserves these checks. Presentation code may query effective permissions
to decide which controls to show. Each protected backend action still checks authority
at execution. A non-HTTP action starts with `authorization.WithDecisionScope`
and passes that context through both `Can` and the service operation. For
admitted tenant targets the transaction manager rechecks permission and the original identities
inside the same repeatable-read snapshot as each protected read or mutation.
This prevents a same-slug replacement between admission and use. The scope and adoption rules are in the
[authorization migration contract](../docs-public/api/authorization-migration.md).

The pipeline validation-history service performs permission checks for trusted
in-process reads. Queued proposal writes reauthorize the initiating principal
and the exact target before provider mutation. Completion-trigger admission
evaluates the captured and current database facts under the same OPA policy.
[Proposal authority](PROPOSAL_AUTHORITY.md) describes the additional provider checks.

### Delegated MCP authorization

`service/mcpauthsvc` owns OAuth discovery and protocol validation for the
deployment's configured issuer and MCP resource. Authorization validates a
pre-registered public client or fetches its Client ID Metadata Document. The
code binding records the issuer, resource, client ID, exact redirect URI and
S256 challenge. Registered HTTP redirects on literal loopback IP addresses
allow the requested port to vary. A client that registers
`http://localhost/callback` can also choose a port when it starts.
An explicit `localhost` port stays fixed. The host, path and query must
match exactly. The code exchange checks the full redirect URI, including
the port chosen at authorization.

Client metadata retrieval uses a dedicated, bounded HTTPS client. The dialer
resolves and checks every address before dialing a vetted literal address.
The fetch uses no redirect, proxy or user credentials. Core uses client
metadata only for identification, grant selection and redirect registration.
The [MCP authorization specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization)
and [Client ID Metadata Document draft](https://datatracker.ietf.org/doc/html/draft-ietf-oauth-client-id-metadata-document-03)
describe these protocol boundaries.

The MCP OAuth migration stores user and machine grants and hashes of opaque codes, access
tokens, refresh tokens and machine client secrets. A user grant pins a
verified user or a specific membership and the user's authentication version.
A user grant with no membership can authenticate only for operations with no
tenant. A tenant grant authenticates only for its recorded organization. The
service checks the issuer, audience and current identity when it authenticates
a token or issues replacements.

Codes last five minutes, access tokens ten minutes, and refresh tokens seven
days from each issuance. The grant expires after thirty days and caps every
credential lifetime. Code consumption and token issuance commit in one
transaction. The grant lock serializes refresh rotation and revocation. Reuse
of a consumed refresh token, or a code presented again with its valid proof,
revokes the family before the service reports the failure. User disconnect
revokes the selected client's grants for that user's tenant.

The daily retention job removes expired machine registrations, expired or
revoked grants, expired consent requests, and expired unused
codes. Expiry uses the database clock. Credential hashes that still support
replay detection or family revocation stay until the grant ends. Disconnected
machine registrations stay until expiry so disconnect can be repeated. The
worker's `mcp_oauth_rows_deleted` count excludes cascaded deletes.

A machine client authenticates with a separately issued secret. Provisioning
pins the current API key and its credential generation for one organization.
Registration expires after ninety days or at the key's expiry, whichever is
earlier. Key rotation, revocation or deletion invalidates the registration.
An archived role also blocks use. The machine principal carries the current
key identity for OPA and has no member identity. Disconnect invalidates every
grant under that registration. Token revocation invalidates one family.
Machine clients receive rotating refresh tokens to support the delegated
machine lifecycle. Each refresh and token revocation requires the same
confidential client proof. See the [OAuth client credentials grant](https://www.rfc-editor.org/rfc/rfc6749.html#section-4.4.3)
and [refresh-token security guidance](https://www.rfc-editor.org/rfc/rfc9700.html#section-4.14.2).

The OAuth route module uses the configured discovery paths and serves token
and revocation requests as form-encoded POSTs. Authorization code redemption
uses a public client ID, and machine exchange uses HTTP Basic client proof.
Token requests require the configured resource indicator. Revocation defaults
to that resource, follows the idempotent OAuth response, and requires client
proof for machine tokens. The module requires an authorization handler and
the shared abuse limiter before it can register. These protocol endpoints sit
outside the product OpenAPI routes. The API mounts them before the product
sub-app when MCP OAuth is enabled. The frontend proxies the protocol paths to
the API and renders the consent pages from the API's typed consent data. Both
processes require the configured HTTPS browser authority and trust forwarded
headers only from their configured proxies. MCP OAuth defaults to disabled
pending the authorization review and acceptance for Core #12.

The same installation setting mounts the shared MCP endpoint on the backend
and its exact proxy path on the frontend. The backend derives the tenant from
the verified access grant, uses the shared authorization and write-admission
checks, and calls the existing application services. Distribution composition
can register tools with reviewed Core policy bindings. The public reference
comes from the Core catalog and OpenAPI source. The `plugins` package
embeds the same reviewed Markdown files used by the optional client plugin.
The HTTP catalog owns MCP skill discovery, grant filtering and resource reads.
See [the MCP schema and transport contract](MCP_SCHEMA_CONTRACT.md).

Browser consent uses the issuer's same-origin Core login and requires a
cookie session and CSRF proof. The prompt shows the client, redirect origin,
resource, account and selected organization. The server keeps the exact
redirect, `state` and PKCE challenge in a five-minute record bound to the
browser session, user, authentication version and membership. Read-only consent is selected by default. The member can explicitly allow
mapped changes. Read-only approval narrows the frozen grant in the same
transaction that consumes the prompt and issues the code. Refresh uses that
same grant scope. Denial consumes
the prompt and revokes its grant. Both responses send the stored `state` and
the [issuer identifier](https://www.rfc-editor.org/rfc/rfc9207.html) to the
registered callback. A cross-origin consent submission shows a continuation
link to that callback so the consent form can retain a same-origin CSP.
An unsupported scope request goes to the verified callback with its state and
the OAuth error.

The optional operation adapter uses the existing HTTP handlers. The
[authorization matrix](../docs-public/api/authorization-matrix.md) records the
delegated principal and target for each mapped operation. Tenant scope issuance
requires an explicit authorization selector. Account and instance scope
issuance use separate reviewed operation mappings. Authorization checks the
grant's frozen operation scope, the stable principal and applicable tenant,
and the current resource-level OPA decision. The protected database transaction repeats
the token and policy checks. New mappings need fresh consent or a new machine
registration.

#### Delegated queue authorization

The enqueue transaction binds the River job to the initiating grant, its
original access credential, stable tenant and resource identities, the
operation scope and the saved request. The worker checks that binding and
current OPA authority on each attempt and in the transaction that publishes
the result. Grant expiry and revocation also apply after an attempt starts.
Dedicated queues prevent older workers from claiming delegated jobs.

| Request path | Queue boundary |
|---|---|
| Publish a pipeline draft or propose a new pipeline | The Git proposal worker checks claim and retry authority and gates proposal metadata. |
| Refresh a draft's existing proposal | The Git worker checks the exact saved proposal and refresh attempt before work and before updating draft state. |
| Refresh data source schema | The schema worker checks the original grant and current import attempt. The executor checks the pinned configuration and credential revision before provider calls. |
| Start a manual or API pipeline run, including backfill intake | The worker checks the captured deployment scope before work. Run results, checkpoints, saved-query history and artifact receipts use the same binding when written. Refused or abandoned runs cannot start downstream failure workflows. |
| Replay a pipeline webhook delivery | The retained delivery keeps the original authorization through automatic retries and crash finalization, even after River removes the first job. A rejected replay cannot trigger a downstream failure workflow. |
| Send an alert destination test | The worker checks the saved destination and Slack credential revision. SMTP checks authority during dispatch for each email recipient. Unconfirmed sends are not retried. |
| Create or resend a member invitation | Native principals only. Invitation and credential authority belongs to the sensitive-action review. |
| Delete a project with remote cleanup | Delegated admission requires a writable saved Git source, separate cleanup consent, and live project delete and source read authority. An isolated worker rechecks the exact retired project, saved source, running attempt and originating OAuth grant or machine registration before provider I/O. It can replace an earlier attempt only before that attempt reaches provider authorization. Cleanup refuses paths shared by other projects on the same remote and branch, including across organizations, without disclosing the other project. GitHub App credentials are restricted to one active installation repository. GitLab OAuth cleanup requires the exact saved repository and the current verified organization connection. |
| Close an account | Session only. Deferred cleanup follows the committed revocation of the account and its credentials. |
| Compile a live Proof receipt with optional deferred publication | A delegated user binds the selected observations and retained receipt to the original grant. The worker rechecks authority on each attempt and before publishing the check. Native and delegated receipts publish to separate check identities. |

Signed webhook intake, scheduled dispatch, completion triggers and retention
maintenance use receiver, captured trigger or system authority. Audit and
notification fan-out from a committed operation records or reports the
committed outcome. Interactive query execution and connection tests wait for
the broker response. Delegated saved reads use connector-specific execution
kinds that bind the grant, query, configuration and credential revision. See
[delegated provider calls](DELEGATED_PROVIDER_CALLS.md) for verified scope and
the remaining provider effects.

Upgrade schedule dispatch along with the workers before admitting delegated
webhook replay. A crash finalizer needs the same authorization as its original
delivery attempt. Upgrade the native Proof webhook and publication workers
before admitting delegated receipt compilation.

The optional machine administration routes use the configured issuer path.
`POST /organizations/{org}/api-keys/{key}/machine-clients` requires a current
browser session, CSRF proof, recent password or MFA authentication, and
`api_keys:update` on the exact parent key. The response delivers the client
secret once and is marked `no-store`. `DELETE` on the same path with a client
ID appended requires a current browser session, CSRF proof, and
`api_keys:delete` on that key. It only disconnects the named registration
under that key. Both operations recheck membership and session generation
inside the mutation transaction and enqueue an audit event without the secret.
The API applies the same MCP OAuth setting to the administration routes.

Account security links to MCP connections when the issuer is enabled. The page
lists approved clients for the signed-in user in the active organization, or
account-only clients when no organization is selected. Disconnect uses the same
scope and checks CSRF, the displayed organization, and the current browser
authentication version. It revokes that client's grants without exposing tokens.

Account creation, invitation acceptance and deletion support optional service
callbacks inside their existing transactions. A callback failure rolls back the
operation. Invitation callbacks also run on accepted-invitation retries.
Frontend presentation extensions can supply account-form components and a
context-bound API request editor. Core owns authentication, CSRF protection and
request forwarding around these extensions.

`frontend.Router` and `CommunityPresentation` own the Community frontend.
Presentation extensions receive only the shell, permissions, request forwarding,
rendering and safe-login-redirect facade; they cannot access sessions or
authentication services directly. Core includes no hosted marketing or private
administration implementation. Consumer-specific services, assets and worker
commands belong in their own repository.

## Import Graph

The application keeps a flat layered shape:

```mermaid
flowchart LR
  backendmain["backend runtime composition"] --> transport["transport/http"]
  backendmain --> service["service"]
  backendmain --> postgres["postgres"]
  frontendmain["frontend/server composition"] --> frontend["frontend"]
  transport --> serverapi["api-schema/gen/server"]
  transport --> service
  transport --> shared["shared packages"]
  transport -->|"metadata and payload validation"| connectors["connector"]
  frontend --> clientapi["api-schema/gen/client"]
  frontend --> shared
  service --> postgres
  backendmain --> executionbroker["service/executionbroker"]
  backendmain --> worker["service/worker and subpackages"]
  executionbroker --> proofevidence["service/proofevidencesvc"]
  executionbroker --> executiondelivery["executiondelivery"]
  worker --> executiondelivery
  service --> connectors
  service --> gitprovider["gitprovider"]
  service --> oauthflow["oauthflow"]
  service --> shared
  postgres --> shared
  connectors --> shared
  connectors --> providerclients["connector-local provider clients"]
  gitprovider --> shared
```

Allowed direction:

| Package area | Responsibility | May import |
|---|---|---|
| `main.go` | Backend API process wiring | Backend config, `transport/http`, `service/*`, `postgres/*`, generated API server types, and shared packages needed to compose the backend process |
| `backend` | Reusable core backend composition | Backend configuration, services, persistence and shared packages; no frontend code |
| `cmd/frontend` | Standalone SSR frontend process wiring | Frontend config, `frontend`, generated API client types, and process-shared packages needed for logging, metrics, tracing, request context, sessions, and proxy behavior |
| Other `cmd/*`, `pkg/fake` | CLI entrypoints and fake data setup | Any application layer needed to compose the specific tool |
| `transport/http` | Backend HTTP request parsing, response mapping, auth/session adapter behavior, and permission checks before protected service calls | `service/*`, shared packages, generated API server types, and connector packages for registry metadata, availability and payload validation. Services and executors construct connectors and call providers. |
| `frontend` | SSR frontend server, Templ rendering, HTMX flows, backend API client calls | `api-schema/gen/client`, `frontend/views`, shared runtime-neutral packages. The runtime-variable comparison uses `pkg/pipeline/runtime` to extract keys from the selected pipeline spec |
| `service` | Business logic, validation, orchestration, and the shared authorization engine package consumed by HTTP handlers | `postgres/*`, connector packages, shared packages |
| `service/pipelinetriggersvc` | Completion resource validation and immutable closure snapshot admission; re-evaluates captured and current permission facts through the shared authorization policy, with persistence locks fencing revocation. The trigger, upstream read and downstream execution each resolve their own target. HTTP continues to use `authorization.Service.Can`. | `postgres/*`, `service/authorization`, shared packages; no provider or queue dispatch |
| `service/proofconfigsvc` | Data-source-owned Proof controls and explicit project/environment assessment targets | `postgres/proofconfig`, `datasourcessvc` repository access verification and webhook setup, `service/authorization` for retained mapping authority, and required audit production. HTTP authorizes requests. The data source determines provider identity. |
| `service/executionbroker` | Backend-neutral persisted execution submission and processing contracts. A claimed proposal executor evaluates current operation-bound facts through the shared OPA policy before provider mutations. | `postgres/*`, connector packages, `proofevidencesvc` restricted execution contracts, shared packages; never `service/worker` or its subpackages |
| `service/filetransfersvc` | Encrypt, seal and verify retained byte streams under live execution claims | `postgres/retainedfiles` through the repository interface, transaction management and shared byte/file contracts; providers remain in connector adapters |
| `service/proofevidencesvc` | Grant-bound selected-resource observations, restricted HTTP/native metadata transport, and backend durable-ledger orchestration and keyless retention | `pkg/proofevidence`, shared host guard, grant-scoped `credentialssvc` reads/checks, and `postgres/proofobservations`, plus `eventrecorder` for atomic lifecycle/retention audits; connector-owned observers implement the neutral metadata contract. Connector observers own fixed native or HTTPS metadata reads under admitted public I/O; see Proof coverage. No provider clients, unrestricted connector operations, Git provider, pipeline runtime, or receipt-read authority. The backend coordinator uses an execution interface implemented by `executionbroker`; the broker constructs trusted connector observers for dispatch, while admission and receipt evaluation reconstruct their plans without provider calls. Executors receive the encrypted operation and return protected metadata, with no ledger or credential-store capability. Bounded backend health callbacks expose only deployment aggregate counts/timestamps to neutral metric collectors, without granting the executor database access. |
| `service/notificationsvc/provider` | Notification delivery provider adapters and safe delivery error classification | Shared provider clients in shared packages and organization-scoped credential resolution; no pipeline data-source prerequisite. `notificationsvc` owns policy routing and durable attempt orchestration. |
| `service/worker`, `service/worker/producer`, `service/worker/consumer` | River worker host and queue adapters | Other allowed service dependencies and shared packages; `backend/runtime.go` composes worker adapters with `service/executionbroker` through `pkg/executiondelivery` |
| `postgres` | Persistence, SQLC-backed repositories, transaction boundaries, DB error mapping | `postgres/dbgen`, shared packages |
| `connector` | Braidplane connector adapters, connector-local provider clients, and normalized connector capabilities | Connector sibling packages, connector-local client packages, and shared packages |
| `pkg/gitprovider` | GitHub/GitLab provider API clients, authenticated change adapters, and provider-neutral proposal/change metadata used by Git-authored pipeline publish, refresh, and Proof ingestion | Shared packages and third-party provider SDKs |
| `pkg/proofevidence` | Runtime-neutral Proof evidence request, authorization, operation, egress, runner-trust, retention, and budget admission contract | Standard library plus `pkg/hostguard`, `pkg/domain/model`, `pkg/slug`, and `pkg/xerror`; never connector clients, Git-provider clients, credentials, persistence, worker queues, or receipt transport |
| `pkg/oauthflow` | Runtime-neutral OAuth helper plumbing such as authorization URLs, state generation/hashing/expiry, token exchange helpers, refresh/revoke request helpers, and safe provider error mapping | Shared packages and OAuth libraries |
| Shared packages | Shared technical helpers and cross-layer value utilities | Standard library, third-party utilities, and explicitly documented Braidplane exceptions |

Forbidden direction:

| From | Must not import | Reason |
|---|---|---|
| `main.go` | `frontend`, `config/frontend`, `api-schema/gen/client` | The backend process must not compose or configure the standalone SSR frontend or frontend API client |
| `cmd/frontend` | `connector/`, `service/*`, `postgres/*`, `transport/http`, `config/backend`, `api-schema/gen/server`, backend-specific shared packages | The standalone frontend calls the backend API instead of in-process backend packages |
| `service` | `transport/http`, `frontend`, `api-schema/gen/*` | Services must not know HTTP handlers, SSR rendering, or generated transport DTOs |
| `service/executionbroker` | `service/worker` and all worker subpackages | The execution broker implements the backend-neutral persisted processor. River adapters and the broker share `pkg/executiondelivery`, and `main.go` composes them; the broker must not depend on its worker adapter. |
| `frontend` | `connector/`, `service/*`, `postgres/*`, `transport/http`, `config/backend`, backend-specific shared packages | Frontend calls the backend API instead of in-process service, repository, transport, connector, queue, or backend storage packages |
| `postgres` | `connector/`, `service/*`, `transport/http`, `frontend`, `api-schema/gen/*` | Persistence must not depend on business services or transport concerns |
| `transport/http` | `postgres/*`, `frontend`, `api-schema/gen/client` | HTTP handlers go through services, use generated server stubs, and must not render frontend SSR packages |
| Connectors | Application services, `backend`, `config`, `postgres`, `transport`, `frontend`, `api-schema/gen`, `pkg/pipeline` | Adapters perform provider I/O from resolved inputs. Core services and composition own application orchestration. |
| Shared packages | `transport/http`, `frontend` | Shared helpers must not depend on application adapter packages |
| `pkg/pipeline/*` | `connector/`, `service/*`, `postgres/*`, `transport/http`, `frontend`, `api-schema/gen/*` | Pipeline spec, graph, validation, payload, run-state, and transform packages are runtime-neutral packages. Service-layer execution belongs in `service/pipelineruntime`. |
| `config/backend` | `config/frontend`, `frontend`, `api-schema/gen/client` | Backend configuration must remain owned by the backend runtime |
| `config/frontend` | `config/backend`, `service/*`, `postgres/*`, `transport/http`, `api-schema/gen/server`, backend-specific shared packages | Frontend configuration must remain owned by the standalone frontend runtime |

Backend-specific shared packages currently denied to frontend code include
connector internals, credential/password crypto helpers, fake/test composition,
email localization, worker queues, provider execution clients, privileged
registration, operator/PR tooling, and pipeline repository storage. Process-shared packages such as logging, metrics, tracing, request
context, HTTP security, validation, slugs, models, and pipeline spec/projection
packages remain available to the frontend.

## Shared package ownership

Owners are code areas. Grouped paths cover subpackages unless separately listed.
Shared packages forbid connector and frontend/HTTP adapters and service/persistence imports
except for queue and named composition below. Shared contracts live in the core module.

| Category / owner | Packages | Allowed consumers and restrictions |
|---|---|---|
| Runtime-neutral / shared domain | `pkg/as`, `pkg/clock`, `pkg/executiondelivery`, `pkg/hostguard`, `pkg/jsonvalue`, `pkg/locale`, `pkg/domain/model`, `pkg/oauthflow`, `pkg/proofevidence`, `pkg/proofidentity`, `pkg/ptr`, `pkg/sinkbinding`, `pkg/uuid` | Application layers/composition. `pkg/domain/model`: backend account types and public pipeline aliases. `pkg/sinkbinding`: names only, including query UI `Input`. Proof evidence has the strict allowlist above. |
| Pipeline-neutral / pipeline contracts | `pkg/pipeline/drift`, `pkg/pipeline/format`, `pkg/pipeline/run` | Backend/pipeline consumers; no generated API imports. Public spec/graph/payload/validation contracts live in `pkg/pipeline`. |
| Contracts | `pkg/contractplan`, `pkg/deploymentplan`, `pkg/odcs` | Services/tests; portable templates, environment-specific immutable envelopes, safe dispatch provenance and validation. Contract-compilation depguard rules apply. |
| BigQuery grant scopes | `pkg/connector/bigquery` | Credential services, the BigQuery connector and backend execution use the same permission checks. This package has no provider I/O or credential lifecycle. It is unavailable to the frontend. |
| Connector-neutral / connector contracts | `pkg/connector/filestream`, `pkg/connector/providercall`, `pkg/connector/result`, `pkg/connector/schemaquota`, `pkg/connector/writegate` | Connectors and backend orchestration. The frontend uses the public pipeline projection. `filestream` owns byte producers, bounded verification and retained-store contracts. `providercall` carries a check to provider I/O. `writegate` carries a sink execution guard to a prepared write. The guards own no policy, storage or provider logic. |
| Process-shared / HTTP and process composition | `pkg/apierror`, `pkg/dbpool`, `pkg/httpsecurity`, `pkg/lifecycle`, `pkg/logging`, `pkg/metrics`, `pkg/reqctx`, `pkg/tracing`, `pkg/validate` | Backend/frontend processes. `pkg/dbpool` opens process-owned connections; frontend uses the external session-store adapter. DB/session plumbing grants no repository access. |
| Backend plumbing / credentials, execution, storage | `pkg/crypto`, `pkg/i18n`, `pkg/queue`, `pkg/repostore` | Backend services/tools; forbidden to frontend. Queue persistence exception below. |
| Provider protocol / connectors and credential lifecycle | `pkg/gitlab/oauth`, `pkg/gitprovider`, `pkg/googleclient`, `pkg/googleoauth`, `pkg/googleworkspace`, `pkg/hubspot/crm`, `pkg/hubspot/oauth`, `pkg/httpoauth`, `pkg/stripeoauth`, `pkg/slack`, `pkg/snowflakewif` | Backend adapters/composition; forbidden to frontend. Protocol/authentication ownership follows Connector Boundary below. `pkg/gitprovider` includes `github`, `pkg/gitlab`, `providerclient`. |
| Application definition contract | `pkg/application` | CLI, editor, services, workers and tests may compile supplied snapshots. Keep Git, execution, persistence and credentials outside the package. |
| Privileged provider protocol | `pkg/spireregistration` | Isolated consumer composition and its own tests; ordinary core application packages cannot import it. |
| Tooling / developer and operator commands | `pkg/depsports`, `pkg/logging/gowrap` | Test setup and generation respectively. Backend tooling is forbidden to frontend; `pkg/logging/gowrap` is a template input. |
| Test/fake composition / fixtures | `pkg/eventtest`, `pkg/fake`, `pkg/testutil`, `pkg/gitprovider/e2e` | Tests/explicit fake-tool composition; may span layers. `pkg/testutil` includes `e2edb`, `fakes`, `pipelinefixture`. Frontend forbidden; production `pkg/eventtest` restrictions below. |

Frontend production consumers: `cmd/frontend` imports
`pkg/apierror`, `pkg/dbpool`, `pkg/lifecycle`, `pkg/logging`, `pkg/metrics`, `pkg/reqctx`, and `pkg/tracing`;
`frontend` imports `pkg/apierror`, `pkg/httpsecurity`, `pkg/logging`, `pkg/metrics`, `pkg/domain/model`, `pkg/ptr`,
`pkg/reqctx`, `pkg/sinkbinding`, `pkg/tracing`, `pkg/uuid`, and `pkg/validate`. `config/frontend` uses only its permitted shared dependencies. Frontend also uses the exact neutral
`pkg/connector/googleworkspace` statement/config contracts. Other connector
metadata uses the pipeline projection; neither exception grants execution.

### Adding a shared package

- Name the owner/category and allowed/forbidden consumers, including processes,
  workers, tooling and tests.
- Choose stable shared contract or process-local plumbing. Reuse existing packages;
  shared contracts live in the core module.
- Update table, depguard and compile-valid fixtures together. Exceptions require
  exact packages and production/test rationale, never entire layer subtrees.

### Shared inputs

`api-schema` owns transport contracts and generated clients. Shared packages may not
import CLI implementation. Process config, the core module,
generators, shared assets and toolchains are product/build inputs. Depguard checks
only Go edges; shared inputs retain broad validation until routing separately
registers or verifies them.
`api-schema.Source` embeds the public contract once and returns an independent
copy to composition roots. A consumer may compose a separate extension without
maintaining another editable copy of the public schema.

## Connector Boundary

Provider clients live inside their connector or in a neutral provider package.
Adapters own provider I/O, operation validation, parameter binding, payload
normalization, optional schema discovery and fixed selected-resource Proof reads.
They accept resolved runtime credentials and enforce operation budgets and trusted
transport policy. Neutral contracts carry payload representations, results,
sink bindings, write guards, schema quotas and Proof metadata. The connector
factory and registry are Core assembly within the subtree. They map data-source
types and decoded inputs to existing provider constructors. Core services own
application-model conversion, persistence, credential lifecycle and orchestration.
HTTP handlers own request authorization. See the
[connector inventory](CONNECTOR_PACKAGE_INVENTORY.md) and
[decision to keep connectors in Core](ADR_CONNECTORS_IN_CORE.md).

## Current Exceptions

| Exception | Current users | Handling |
|---|---|---|
| `pkg/fake`, `pkg/testutil`, `pkg/eventtest` span layers | Tests/fake wiring | Excluded from shared package production rules; production `pkg/eventtest` importers must be named composition packages. |
| `service/**/*_test.go`, `transport/http/**/*_test.go` span HTTP/services/persistence | Unit/E2E composition | The service and HTTP rules exclude tests. Connector, provider and pipeline rules apply to tests. |
| `pkg/pipeline/run` | `connector/googleworkspace/native_test.go` | Exact import in this file for pipeline payload compatibility. |
| `pkg/pipeline/payload`, `pkg/pipeline/transform/sql` | `connector/ftp/e2e/sql_transform_test.go` | Exact imports in this file for FTP-to-SQL transform coverage. |
| `pkg/queue` imports `postgres`, `postgres/executionrequests` | River transactions/execution requests | Exact ports in a lax rule; services/other repositories forbidden. |
| Frontend imports `pkg/sinkbinding`, `pkg/connector/googleworkspace` | Query binding names/Workspace contracts | Exact neutral packages; subpackages/other connectors forbidden. |

## Enforcement

`.golangci.yml` selectors anchor to `${base-path}`, the root config directory
(`run.relative-path-mode: cfg`). Absolute selectors distinguish the PostgreSQL
connector from the top-level persistence packages. `task lint` runs
`python3 scripts/test_package_boundaries.py`, which compiles disposable fixture
packages and runs the real pinned linter with the checked-in config. Allowed
edges must produce no diagnostic and forbidden edges must report the expected
rule. Fixtures cover direct and nested paths, test exceptions, queue ports,
Proof and providers.

When changing the package graph:

1. Update this document first with the intended dependency direction.
2. Add or update the matching `depguard` rule in `.golangci.yml`.
3. If an exception is unavoidable, add the narrowest possible `allow` entry and
   document the exception in this file with the affected packages and why it is
   temporary or intentional.
4. Prefer an immediate refactor when the dependency is small and local.
   Otherwise, keep the allowlist explicit and track the refactor as separate
   issue work.
5. Run `task lint` before handing off the change.

Do not add broad allowlists such as all of `service/*` into `frontend`,
`postgres`, or shared packages. Allow only the exact package that currently needs the
exception.

## Snowflake identity lifecycle

`service/snowflakewifsvc` owns desired organization/connection/account identity
state, transactional reconciliation, and fixed lifecycle audit metadata.
`postgres/snowflakewif` owns its SQLC-backed persistence and the narrow public
readiness capability. Connection mutations in `service/datasourcessvc` update
intent in their existing transaction. Revocation tombstones survive soft deletion;
hard deletion is restricted until registration cleanup completes.

Consumer distributions own privileged reconciliation process wiring and the
SPIRE Server API socket. `pkg/spireregistration` provides the isolated
registration protocol adapter; ordinary core application packages cannot import
it. Executors receive only the Workload API socket and database readiness
capability, without binding-table or registration administration rights.
`pkg/snowflakewif` validates public claims and fresh JWT-SVIDs.

Core authorization accepts registered operations and `model.Resource` values.
Consumers enforce private permission families in their own authorization boundary.
Core profile ownership rules remain limited to the current account subject.
