# API reference

Use the Braidplane API for automation and direct integrations. Most resources
belong to an organization, and pipeline resources also name a project and
environment in the URL.

This page explains the common conventions. The
[OpenAPI specification]({{ public_openapi_url }}) is the complete reference for
paths, request bodies, response schemas, and validation rules.

See the [Public Beta API contract](alpha.md) for
version matching, authentication exceptions, upgrades and execution retries.
Use the policy and OpenAPI document from the same release as your application.

See the [authorization matrix](authorization-matrix.md) for route permissions, accepted principals and target selection.

For catalog admission, pipeline mappings and the meaning of contract evidence,
see [ODCS support and enforcement](../getting-started/odcs-support.md).

## MCP client compatibility

MCP is off by default. The [Streamable HTTP tool catalog](mcp-tools.md)
describes both protocol revisions. The table shows published client results
through [v0.6.0-rc.44](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.44).

| Client | 2026-07-28 | 2025-11-25 |
|---|---|---|
| Codex CLI | Unverified | Unverified |
| Claude Code | Unverified | Unverified |
| Claude Desktop | Unverified | Unverified |
| Cursor | Unverified | Unverified |
| GitHub Copilot in VS Code | Unverified | Unverified |

No client version has a published pass for installation, OAuth connection,
inspection, an authorized change, browser handoff and disconnect on this candidate.
Treat these combinations as unsupported until the
[client tests](https://github.com/Braidplane/braidplane-core/issues/17)
record the exact client, Core build and protocol. A successful handshake alone
cannot verify permissions or recovery. The [named pipeline workflow](https://github.com/Braidplane/braidplane-core/issues/561)
also needs a run link that opens the same resource in a fresh authorized session.

## Base URL

Use your installation's HTTPS origin with the `/api` prefix, for example
`https://braidplane.example/api`. Community serves the API on the same origin
as the application. Send tokens only to the installation you intend to use.

## Authentication

Send a personal access token or organization API key as a bearer token:

```http
Authorization: Bearer <token>
```

Personal access tokens act as you and use your current workspace membership and
permissions. Organization API keys are machine identities for automation. Give
either credential only the permissions it needs, and keep it out of source
files, pipeline specifications, logs, and support messages.

Create a personal access token under **Account → Security → Personal access
tokens**. Organization administrators can create API keys with the API or CLI.
The raw value is shown once.

### Check your effective permissions

Request `GET /api/organizations/{slug}/authorization/permissions` for your
organization-wide permissions. To inspect a pipeline, pass
`target_kind=pipelines&project_slug=my-project&target_slug=my-pipeline`. The
response lists each allowed resource and action for that target. For example,
`{"permissions":[{"resource":"pipelines","action":"read"}]}` permits reading
the selected pipeline. An empty list means the principal has no usable
permissions there. The endpoint returns the same empty list for a missing
target and for a target in a different tenant.

For project-owned data source references, include `project_datasource_bindings=true`.
Access to the referenced organization data source requires its own decision.
Some operations also require a session, credential opt-in, access to a second
resource, or write admission. The endpoint always evaluates the authenticated
caller. See [adopting scoped role grants](authorization-migration.md) for
inheritance, wildcard behavior and revocation.

## Make a request

This example fetches one workspace. `read -s` keeps the token out of shell
history and off the screen:

```bash
export BRAIDPLANE_API_URL='https://braidplane.example/api'
export BRAIDPLANE_ORG='<workspace-slug>'
read -r -s -p 'Braidplane token: ' BRAIDPLANE_TOKEN
printf '\n'

curl --fail-with-body --silent --show-error \
  --header "Authorization: Bearer $BRAIDPLANE_TOKEN" \
  "$BRAIDPLANE_API_URL/organizations/$BRAIDPLANE_ORG"

unset BRAIDPLANE_TOKEN
```

A successful response is JSON describing the workspace.
Use [resource slugs](resource-slugs.md) from API responses and URLs. Edit a
display name to relabel a resource. Its slug stays fixed.

## Common resource paths

| Task | Method and path |
|---|---|
| Get a workspace | `GET /organizations/{organization}` |
| List data sources | `GET /organizations/{organization}/data-sources` |
| Test a saved data source | `POST /organizations/{organization}/data-sources/{data_source}/test-connection` |
| List pipelines | `GET /organizations/{organization}/projects/{project}/pipelines` |
| Validate a pipeline | `POST /organizations/{organization}/projects/{project}/environments/{environment}/pipeline-validation` |
| Execute a deployed pipeline | `POST /organizations/{organization}/projects/{project}/environments/{environment}/pipelines/{pipeline}:execute` |
| List runs | `GET /organizations/{organization}/projects/{project}/environments/{environment}/runs` |

The OpenAPI specification lists required bodies, permissions, and every
response for these routes.

## Pagination

For collections that accept `limit`, `cursor`, and `direction`, the default
page size is 20 and the allowed range is 1–100. Keep the same organization,
project, environment, filters, and sort as you move between pages. Use the
cursors exactly as returned, including URL encoding when you put one in a query.
The corresponding MCP product tools use the same fields under `query`.

| To open | Send |
| --- | --- |
| First page | Omit `cursor` and `direction`. |
| Next page | Set `cursor` to `next_cursor` and `direction=next`. |
| Previous page | Set `cursor` to `prev_cursor` and `direction=prev`. |
| Last window of results | Send `direction=prev` and omit `cursor`. |

Availability follows the cursor fields. Missing or null means that direction
has no link. `has_more` describes the next direction even after navigating
backward. Empty pages carry no cursors. Both directions return the same display
order. A collection with tied sort values uses a second key to order them.
The last window can overlap a page reached by moving forward from the start.

Malformed cursors return HTTP 400. Version, deployment, role grant, and filtered trigger
cursors also return HTTP 400 when reused for a different scope or filter.
A cursor marks a position in a live list. If the boundary row moves or disappears,
the server reads from the recorded position and may return an empty page. Start
from the first page when a cursor fails or a changing list needs to be refreshed.

Pipeline versions, deployments, and role grants retain the full legacy result
when all page parameters are omitted. Send `limit=20` to request the first bounded page.
The CLI accepts the same options as `--limit`, `--cursor`, and `--direction`
for paged list commands. In the console, **Previous** and **Next** follow the
available cursors and preserve the current filters.

Some endpoints provide a fixed recent window or a complete settings catalog.
Use the continuation fields in the relevant OpenAPI operation. Google Workspace
discovery uses `page_token` with the returned `next_page_token`. MCP protocol
pagination, such as `tools/list`, follows the MCP specification.

## Errors

Errors use a common JSON wrapper:

```json
{
  "error": {
    "code": "ENTITY_NAME_INVALID",
    "message": "Entity name must be between 1 and 100 characters",
    "request_id": "550e8400-e29b-41d4-a716-446655440000"
  }
}
```

Use `code` for program logic, show `message` to a person, and keep `request_id`
when contacting support. Validation errors can also include field-level
details. Never expose your bearer token in a support request.

## Pipeline request behavior

- Select project environments explicitly for environment-aware validation,
  deployment, binding, and run operations.
- An accepted execution is asynchronous. Keep the returned run slug and poll
  its run resource until it reaches `succeeded`, `failed`, or `canceled`.
- The `input` object in execution and checkpoint-bootstrap requests can lose
  numeric precision when the API reads it. Use strings for identifiers or exact
  decimal values when the pipeline accepts them. Otherwise, verify the target
  server's numeric behavior before starting a run or bootstrapping checkpoints.
- Handle validation, authentication, authorization, missing-resource, and
  conflict responses according to the status and schema in the OpenAPI
  document.
