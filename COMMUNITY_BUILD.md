# Community build and validation

Build the Community backend, frontend and CLI from this repository.

## Toolchain and source

Use Bash, Git, Python 3, OpenSSL, curl, tar, xz, Go and Task. The wrappers select
Go 1.26.12, Node 24.19.0 and npm 11.17.0 from `ci/toolchain/versions.env`. They download public
releases into local caches; Go modules and frontend packages use their lockfiles.
The public CLI lives in `cli/`; shared neutral contracts live in `pkg/`.
Both use the root Go module. Build from this root
with `GOWORK=off`; no Community build tag is needed.

## Worktrees

Create a sibling checkout with `task worktree-create name=my-feature`. After
merging and archiving any evidence, run `task worktree-remove name=my-feature`
from the main checkout. Removal requires an attached branch preserving HEAD and
refuses the current, dirty, locked or unregistered checkout and symbolic links.
Preserve detached work on a branch before removal; unmerged branches are retained.

Ignored build output and caches are deleted with the checkout. Retained
`.worktree/community` keys and runtime state block removal: stop the owned
application, preserve its keys with its database, and move the retained directory
somewhere safe first. The task does not stop services or delete Docker resources.

## Executables and unit tests

```sh
task build
task test
task lint
```

`task build` produces `out/braidplane-server`, `out/braidplane-admin`, `out/frontend`, `out/migrate`,
`out/braidplane` and the ignored `frontend/assets/css/app.css`. The server runs
API, worker and executor roles. The standalone frontend uses Community routes.

Tests use synthetic fixtures. `test-go` excludes dependency-backed `e2e` packages;
`task test-go-e2e` discovers and runs all Go E2E packages without a package or
test-name allowlist. Packages run sequentially within each shard on disposable fixtures;
Docker, OpenSSL, Python 3 and matching PostgreSQL recovery clients
must be available. Suites own their provider, SPIRE, SMTP and private-network
fixtures. The native crash/rescue rehearsal uses production River timing, real worker
crashes and a paused worker returning after replacement. It checks durable write
claims, retained-input recovery and provider readback. CI partitions the suite across four standard
shards and one delegated authorization shard. See [quality gates](doc/QUALITY_GATES.md)
for timeouts. Missing, skipped or failed packages fail the task.
Run a partition locally with zero-based `GO_E2E_SHARD_INDEX` and
`GO_E2E_SHARD_COUNT`; omitting both runs the complete suite sequentially.
`test-cli` and `test-js` cover the public CLI and browser-side logic. Browser
journeys use `task test-e2e` and its documented runtime fixtures.
`test-go` prepares the pinned CUE tool before running tests so tool compilation
is outside the per-test timeout.

For local Unix-socket daemons selected through Docker contexts, Go E2E may report
`rootless Docker not found` even when `docker info` succeeds. Confirm that the
current context is your local test daemon, then export its endpoint for Go clients:

```sh
docker context show
docker context inspect --format '{{.Endpoints.docker.Host}}'
export DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"
task test-go-e2e
```

If Docker's automatic network pools are exhausted, set
`BRAIDPLANE_E2E_NETWORK_SUBNET` to an explicitly chosen unused IPv4 CIDR before
running S3-backed tests. Check it against Docker networks and host routes first.
The value configures only the new package-owned network; normal cleanup and the
resource reaper remain enabled. An unset value uses Docker's automatic pool.
An explicit CIDR can serve only one fixture package at a time: run a single
package, use Go's `-p 1`, or choose separate unused CIDRs for concurrent runs.
No existing network or daemon configuration is changed. Package-owned fixture
ports bind to loopback; FTP retains its explicit passive-port mapping.


## Bruno API tests

`task test-bruno` installs the locked Bruno CLI, seeds synthetic users,
organizations, an API key and a project through `cmd/fake --core-only`, then runs
the collection in `bruno/`. It checks authenticated organization/project reads,
missing authentication and rejection of access to another existing organization.
Failed requests and assertions fail the task.

The existing API collections live in [`api-schema/bruno`](api-schema/bruno/README.md).
`task bruno-ci` runs all candidate-local requests with an execution-inventory
check. It requires the owned connector and Git fixtures in addition to the
application runtime. The required Bruno CI job runs both API suites independently
of the Playwright job.

Start an owned local runtime with `task dev`. In a separate shell, set the same
`DB_*` configuration and load that runtime's keys before running the tests:

```sh
source .worktree/community/keys.env
export DB_HOST=127.0.0.1 DB_PORT=35432 DB_USER=postgres
export DB_PASSWORD=postgres DB_DATABASE=braidplane DB_SSL_MODE=disable
export BRUNO_BASE_URL=http://127.0.0.1:3001/api
task test-bruno
```

The seeder writes to the selected database. Use disposable synthetic data and
match the URL, database and keys to the same runtime. Seed credentials stay in
the runner process; CI does not upload request/response reports.

## Code generation and database validation

Prepare a disposable core-only PostgreSQL database. Set `DB_HOST`, `DB_PORT`,
`DB_USER`, `DB_PASSWORD`, `DB_DATABASE` and `DB_SSL_MODE` for the migrator. Set
`DATABASE_URL` to that same database for SQLC. Credentials belong in the process
environment. These commands do not start or reset a database:

```sh
task migrate-run
task generate
```

The core catalog uses `core_schema_migrations`. `generate` projects the public
API, CLI client, Templ templates, enums, logging wrappers and SQLC outputs. It
also prepares SQLC queries against the selected database. Commit source and
regenerated files together. `task ci` applies the core catalog, regenerates,
tests, lints and builds. CI checks the generated tree remains clean.

Community installs use the core catalog. Never apply a fresh baseline over
existing application tables.

River v0.51.2 requires core migration 4. It applies River main migrations 7 and
8 forward, retaining queued and running jobs while removing River's unused
client tables. Apply the pending core catalog before starting the upgraded
application. Keep the original baseline unchanged on existing installations.

## Containers

One Dockerfile owns four targets, each using public digest-pinned base images:

```sh
docker build --target backend -t braidplane-core-backend:local .
docker build --target frontend -t braidplane-core-frontend:local .
docker build --target migrate -t braidplane-core-migrate:local .
docker build --target cli -t braidplane-core-cli:local .
```

`task containers` builds all four locally. Images run as UID/GID 65532. The
backend includes Git/OpenSSH and TLS roots; the frontend includes built CSS,
static assets and canonical icons. The migrator includes the core catalog.
The CLI has a writable temporary home; mount a protected configuration directory
when persistent authentication is required.

The checked-in `config.toml` supplies local defaults. Configure reachable
container database/API addresses and other settings through `CONFIG.md`; local
`localhost` defaults refer to the container itself. Provider credentials and
email delivery are needed only for the configured product flows. GitHub App configuration is optional. An incomplete App configuration is rejected.

## Run locally

```sh
task dev
```

This development command explicitly enables public signup unless
`SELF_SERVICE_REGISTRATION_ENABLED=false` is set. Normal configuration defaults
to closed registration.

This builds the executables and CSS, starts loopback PostgreSQL and Mailpit,
applies core migrations, and runs API, worker and frontend processes. Open
<http://127.0.0.1:3002> and create an account. Verification messages appear in
Mailpit at <http://127.0.0.1:38025>. GitHub and Google credentials are optional;
configure them only to use their integrations.

Ctrl-C stops the three application processes. The database and Mailpit remain
available; `docker compose -p braidplane-community stop` stops them. Run
`task dev` again to restart. Keep the same Compose project and containers.
Deleting containers or volumes can discard the development database.

Application keys are created once in `.worktree/community/keys.env` with mode
0600. Keep them with the database: encrypted data requires its original key.
Startup refuses to generate replacements when a database container already
exists. Mailpit's local TLS identity is also reused. Logs are written to
`.worktree/community/*.log`. These synthetic credentials and certificates are
for local development.

Defaults use Compose project `braidplane-community` and ports 35432 (database),
31025 (SMTP), 38025 (Mailpit), 3001 (API), 3002 (frontend) and 3003 (worker).
Override `COMPOSE_PROJECT_NAME`, `DB_PORT`, `MAILPIT_SMTP_PORT`,
`MAILPIT_WEB_PORT`, `SERVER_PORT`, `FRONTEND_SERVER_PORT` or
`COMMUNITY_WORKER_PORT` before starting if those names or ports are in use.
Each process needs a distinct port.

For a closed installation, use the local
[first-administrator bootstrap](doc/INSTANCE_ADMIN.md#first-administrator-with-closed-registration).
With development signup enabled, create and verify the first account normally, then use the local
[instance administrator command](doc/INSTANCE_ADMIN.md) to grant its global
administrator role. Account creation never grants that role automatically.
The same command manages additional administrators and prevents revoking the
last one.

Browser and connector E2E fixtures have separate requirements; see
[frontend E2E](frontend/e2e/README.md). Starting the application alone does not
qualify those journeys.

### Test MCP over loopback HTTPS

Use a fresh checkout, Docker Compose, the [build tools](#toolchain-and-source),
a disposable browser profile and Codex CLI. This example uses Codex CLI 0.177.4.
Use only synthetic data on a trusted development machine. Local processes can
reach the internal HTTP ports. Keep MCP disabled outside isolated fixtures
as described in [Delegated MCP](CONFIG.md#delegated-mcp).

Pick an unused Compose project and seven free ports. Keep this shell for
teardown. Change the example ports together with the URLs below if needed.

```sh
export COMPOSE_PROJECT_NAME="community-mcp-$$"
export DB_PORT=47210 MAILPIT_SMTP_PORT=47211 MAILPIT_WEB_PORT=47212
export SERVER_PORT=47213 FRONTEND_SERVER_PORT=47214 COMMUNITY_WORKER_PORT=47215
export COMMUNITY_HTTPS_PORT=47216
task dev-https
```

The launcher builds a loopback proxy with the pinned Go toolchain. The API
and frontend share one HTTPS origin, set secure cookies and trust only
127.0.0.1 for forwarded headers. The proxy replaces client-supplied forwarding
headers. Without overrides, HTTPS uses port 3443 and a Compose project derived
from the checkout path. The other ports and retained keys follow `task dev`.

In a second shell, replace the CA path with the printed **Local HTTPS CA**
path. Each start creates a new CA. Its private key and the server key stay in
memory. The certificate lasts 24 hours.

```sh
origin=https://127.0.0.1:47216
ca='/path/from/launcher/ca.pem'
curl -fsS --cacert "$ca" "$origin/.well-known/oauth-protected-resource/api/mcp"
curl -fsS --cacert "$ca" "$origin/.well-known/oauth-authorization-server/oauth/mcp"
```

Check that `resource` ends in `/api/mcp` and `issuer` ends in `/oauth/mcp`.
Both must start with the exact origin above.

Trust the printed CA only in a disposable browser profile. For example, in
a new Firefox profile open Settings → Privacy & Security → Certificates →
View Certificates → Authorities. Import the CA for website identification.
Never install it system-wide. Open <https://127.0.0.1:47216>, register a
synthetic user such as `sample721@example.com`, verify the address using
[local Mailpit](http://127.0.0.1:47212) and sign in.

Use a separate Codex home in the second shell. The launcher registers a
public client with a fixed callback path and a variable loopback port.
Let Codex discover the resource. Adding it again can cause `invalid_request`.

```sh
export CODEX_HOME="$(mktemp -d)"
cat > "$CODEX_HOME/config.toml" <<EOF_CONFIG
mcp_oauth_credentials_store = "file"

[mcp_servers.local721]
url = "$origin/api/mcp"

[mcp_servers.local721.oauth]
client_id = "community-codex"
callback_url = "http://127.0.0.1/callback"
EOF_CONFIG
CODEX_CA_CERTIFICATE="$ca" codex mcp login local721
```

Open the printed authorization URL in the disposable profile. Close any
automatically opened tab in your usual browser. Check the resource and
callback, choose **Account only** and **Read only**, then **Allow access**
and **Continue**. Wait for Codex to confirm login.

For an interactive check, run `CODEX_CA_CERTIFICATE="$ca" codex` in the
same shell. Interactive use needs a Codex account in this temporary home.
Ask “Call only local721's get_user_profile with no arguments. What email
did it return?” Check for the synthetic address. To check locally without
a model, use Codex app-server's `mcpServer/tool/call` with an active
`threadId`, server `local721`, tool `get_user_profile` and arguments `{}`.

If TLS verification fails, check the current CA path and restart the client
after each launcher restart. A 421 means the host or port differs. Use
`127.0.0.1` throughout, including in the browser. A 404 on POST to `/api/mcp`
or discovery redirecting to sign-in can mean you reached ordinary `task dev`
or an internal port. Check the printed HTTPS URL and
`.worktree/community/*.log`. Never disable certificate checks.

Open [account-only connections](https://127.0.0.1:47216/oauth/mcp/grants?account_only=1)
and disconnect `community-codex`. Confirm it disappears. Quit the client,
then run `CODEX_CA_CERTIFICATE="$ca" codex mcp logout local721` and
`codex mcp remove local721`. Delete the disposable browser profile and
the temporary directory created by `mktemp`. Close that shell.

Press Ctrl-C in the first shell. This removes the temporary CA and client
registration file. To discard **only this disposable database and mail**,
verify the printed project matches the first shell, then run
`docker compose -p "$COMPOSE_PROJECT_NAME" down -v`. Check that
`docker compose -p "$COMPOSE_PROJECT_NAME" ps -a` is empty. Discard
`.worktree/community` only if no retained database needs its keys.

## Run a pipeline fixture from a folder

Use this source-checkout command on a disposable local instance you own.
It uses Docker Compose 2.24.4 or newer, Git, and the OpenSSH client tools.
Start the API and worker with the existing local connector settings:

```sh
ALLOW_PRIVATE_DATA_SOURCE_HOSTS=true ALLOW_PLAINTEXT_CONNECTORS=true task dev
```

In another shell, run the checked-in synthetic example. If you changed
`COMPOSE_PROJECT_NAME` or `SERVER_PORT`, export the same values in this shell.

```sh
task pipeline-fixture -- examples/pipelines/local-fixture
```

By default the command creates a synthetic organization and development project.
It imports the authored pipeline from its loopback Git repository, applies the
declared bindings, deploys to `dev`, and waits for the run. The output shows the
Core `version`, `fixture_ref`, `run_id` and terminal status. An unchanged rerun
reports `snapshot=reused` and `deployment=reused` and starts a fresh run.

### Declare the fixture

Keep `fixture.json` in the folder. Set `pipeline` to the relative path of a
Core pipeline YAML or JSON file. The runner accepts the step types and graph
Core supports for manual execution. List any extra files by relative path in `files`. The command
archives these files and the original pipeline without changing the folder.

- `bindings` maps each pipeline `data_source_ref` to a saved Core data-source
  slug in the target organization. Use an empty object for a pipeline with
  zero data-source references. Bind Git sinks to a separate saved data source.
- `git_reads` maps inline Git read step slugs to declared files. Bind those
  steps to `@git` and use literal paths without template markers. The runner
  points each read at its file in the retained
  snapshot. Core determines the file formats and options the read supports.
- `transform_sql` maps SQL transform step slugs to declared SQL files.
- `run_input` supplies non-secret Core run input. For compiled pipelines, the
  optional `compile` and `resolution_inputs` fields accept Core's compilation
  selectors and deployment resolution inputs.

To use existing connections, saved operations, runtime variables or contracts,
prepare them in a developer-owned local organization and a dedicated fixture
project with `dev` enabled. Use a separate project for each fixture folder. Set `BRAIDPLANE_PAT` to your local personal access
token and select the organization and project:

```sh
task pipeline-fixture -- --organization local-org --project fixture-project /path/to/fixture
```

Core enforces permissions, connector destination policy and deployment
requirements. The Git snapshot pins the declared files and selectors.
Existing connected systems and Core resources follow their own lifecycles.

### CSV to MySQL example

The [checked-in example](examples/pipelines/local-fixture/fixture.json) reads a
CSV from `@git`, loads a SQL transform from a file, and upserts the result by
`sku`. The `@mysql` binding starts the disposable MySQL test service. The
example uses `mysql_queries` to name a saved operation and its declared SQL
file. Give a changed MySQL operation a new slug to preserve earlier runs.

Read the two synthetic products using the `compose_project` value from the run:

```sh
docker exec -e MYSQL_PWD=braidplanepass COMPOSE_PROJECT-mysql-connector-test \
  mysql -u braidplane braidplane -e "SELECT sku, name FROM products WHERE sku IN ('ALPHA', 'BETA') ORDER BY sku"
```

The example produces `ALPHA, ALPHA` and `BETA, BETA`. Rows whose keys are
absent from a new version remain in MySQL.

### Select an earlier snapshot

Change the files and rerun the same command. Keep the pipeline slug and folder
path stable. Pass a full Core version hash to select the snapshot from which
that version was imported. Supply the same organization and project flags if
you used them for the original run:

```sh
task pipeline-fixture -- --version FULL_SPEC_HASH examples/pipelines/local-fixture
```

Core can reuse the same version hash for snapshots with identical pipeline
specs. Use `--ref REF` with the printed `fixture_ref` to select the exact
snapshot, including its bindings and run input. Keep the scratch Compose
project, its volumes, and `.worktree/pipeline-fixtures` with the local
application state.

The command owns this scratch project's pipeline deployment. A failure names
its stage, such as `import` or `run`. Fix an import error in your folder and
rerun. If submission or waiting fails, look up the reported run ID in Core.
If the run exists, wait for a terminal status before starting another run.

## CI and artifacts

The [CI trust boundary](doc/CI_TRUST_BOUNDARY.md) describes validation isolation,
cache rules and release safeguards.

`.github/workflows/ci.yml` uses disposable `ubuntu-24.04` GitHub-hosted runners,
read-only repository tokens and synthetic fixtures. It regenerates, tests,
lints and builds Core and the CLI, builds the docs strictly, runs every Go E2E
package through `task test-go-e2e`, runs the critical browser profile, and builds
all four container targets. Independent browser and Bruno jobs each own a disposable
runtime; any failed request or assertion fails its required job. The image targets
share one Buildx builder so compilation can be reused within the job. The Go E2E
packages run sequentially on fixtures they
own; skipped or missing tests fail the check.

`verify (lint)` and `verify (test)` run separately. Both regenerate and check
generated files; the test job also builds the executables. Go E2E, Playwright and
Bruno start only after both checks pass, then run in parallel. Docs and container
builds start independently.

The `community-gate` job has no token permissions or checkout. It fails if any
required validation job fails, is cancelled or is skipped. Protect changes to
workflows and checks with required review: a PR can change its own check code.

Caches hold dependencies, compiled tools, browser binaries and fixture image
layers. Runtime volumes, credentials, sessions, keys and Docker daemon state
stay out of them. A cache miss must run the same required suites. Validation
does not publish images or deploy.

On pushes to Core main, the unit job and five Go E2E shards
measure statements across the same non-E2E Go packages, including the CLI.
Each job retains a compact profile for one day. After CI succeeds, the
[coverage workflow](.github/workflows/coverage.yml) combines all six profiles
and publishes the result to [Codecov](https://app.codecov.io/gh/Braidplane/braidplane-core).
A statement counts once even if multiple suites cover it. Go files with a
standard generated-code header are excluded. Codecov reports line coverage,
which can differ from Go statement coverage.

For an authorized maintainer rehearsal without repository cache reuse:

```sh
gh workflow run ci.yml --ref <reviewed-branch> -f cold_cache=true
```

The dispatch-only input defaults to false. It skips repository cache restore
and save, pulls fixture images without archived layers, and disables Docker
cache import/export and layer reuse. The required suites and job timeouts stay
the same. Fresh hosted VMs still include GitHub's preinstalled software.

### Public contribution acceptance

Keep outside-fork workflow runs awaiting maintainer approval until the actual
public destination passes its fork and trust checks. Before approving a
controlled fork rehearsal:

1. Read back fork approval, token and secret-delivery policies and repository
   and organization runner access. Public candidate code must use disposable
   hosted VMs, with no access to private runners or product administration.
2. Run a real external fork PR against the exact candidate. Record required-suite
   completeness, runner resources, approval behavior and denied write/secret
   access. A same-repository rehearsal cannot prove GitHub's fork controls.
3. Verify default-branch rules, require `community-gate`, and protect workflow
   changes with the approved review policy.
4. Review the fork, cache, artifact and runner-isolation results with the trust
   owner. Keep ordinary outside-fork runs unapproved if any required check fails.

Hosted runners have Internet access. Read-only tokens and absent secrets do not
establish network isolation. Release preparation and publication need separate
qualification through the main-only release workflow. Maintainer-reviewed labels
authorize automatic v0 prereleases, including breaking changes marked in the
notes. Stable publication requires an explicit promotion dispatch. Release jobs must verify reviewed source and artifacts without restoring Community caches.

For release procedures and runner isolation requirements, see
[CI trust boundary](doc/CI_TRUST_BOUNDARY.md). Reviewers classify merged changes
with release labels; successful exact main CI automatically prepares a candidate
with generated version/changelog metadata as described in [Core release versioning and recovery](doc/CORE_RELEASE_AUTOMATION.md),
which also covers exact-artifact tags, downstream identities and retry recovery.

## Documentation

Install Python 3.12 and Task, then run the same gate used by CI:

```sh
task docs-check
```

The task creates `.worktree/docs-venv`, installs hash-locked wheels, runs gate
regression tests, checks the Markdown inventory and local links/anchors, and
builds `mkdocs.public.yml` with `--strict` into `out/docs`. It uses reserved
staging URLs and runs directly from this checkout.
See [documentation policy](doc/DOCUMENTATION.md) for navigation and exclusions.

For customer-owned secrets and self-hosted network configuration,
see [custody and network boundaries](doc/SELF_HOSTED_CUSTODY.md).
