# Core schema reuse for MCP

Core REST and the public CLI use OpenAPI 3.0.4. A catalog mapping can call
`apischema.MCPObjectSchema(componentName)` from `api-schema` for an input or
structured output object. It reads the embedded Core source and emits a standalone
JSON Schema 2020-12 document. `apischema.MCPOperationSchema` projects a reviewed
operation from the same source. The tool registration selects the operation,
success status and any fields the delegated response omits. Core shares this
projection with the [public MCP reference](../docs-public/api/mcp-tools.md).

## Instance inventory

Core's organization inventory tool requires a separate read-only instance grant.
A current super admin can select instance inventory on Core's OAuth consent page
and disconnect the grant from MCP connections. The grant authorizes only the
mapped instance inventory tools. If the user loses the super-admin role, Core revokes the
instance grant and requires new consent if that role is later restored.

## Compatibility decision

The 3.1 trial converted nullable CLI types to a union with null and included
JSON null in nullable enums. oapi-codegen v2.8.2 emitted a Go string constant
`"<nil>"` and accepted it in `Valid()`. The CLI trial also renamed public enum
constants. These change generated client behavior. Recheck the following probe
before migrating the REST source. Its Go enum should contain exactly the two
declared string values.

```sh
bash scripts/go-toolchain.sh tool -modfile=tools/go.mod oapi-codegen \
  -generate types,skip-prune -package probe api-schema/testdata/nullable-enum-3.1.yml
```

- The generator is pinned to v2.8.2. It includes the v2.8.1 strict request
  binding changes and validates generator inputs and their referenced schemas.
  See the [generator release](https://github.com/oapi-codegen/oapi-codegen/releases/tag/v2.8.2).
- The generated runtime is v1.9.0. The Core Fiber v3.5.0 adapter uses
  kin-openapi v0.152.0 for request validation and passes the validated value to
  generated strict handlers through Fiber locals. The generator and runtime
  both support this binding contract. See the [runtime release](https://github.com/oapi-codegen/runtime/releases/tag/v1.9.0).
- The newest parser tested, v0.153.0, changed YAML import behavior. The HTTP
  connector suite detected different numeric-key normalization, rejection of
  binary-tagged description strings, and a missing uppercase generic reference.
  v0.152.0 passes those fixtures and includes the fix for concurrent request
  defaults in [GHSA-g3f9-hcw7-r9w2](https://github.com/getkin/kin-openapi/security/advisories/GHSA-g3f9-hcw7-r9w2).
  Generator and application share that pin.
  See the [parser release](https://github.com/getkin/kin-openapi/releases/tag/v0.153.0).
- Semantic tests compile the exported documents with
  santhosh-tekuri/jsonschema/v6 v6.0.3 and enable format assertions.

## Export contract

Required properties and nullable values are independent. A nullable schema
accepts either its entire original schema or JSON null, including Core's nullable
`allOf` references. Enums, oneOf/anyOf/allOf, negation, arrays, typed maps,
open/closed objects, patterns, and size and numeric bounds retain their
constraints. Exclusive bounds become numeric. Enable format assertions for
date-time, email, uuid and uri. The exporter carries the OpenAPI numeric format
annotations and preserves the declared numeric bounds.

Only reachable local schema references enter `$defs`. Private extensions,
readOnly/writeOnly schemas, external or missing references,
reference siblings and unknown keywords or formats cause export to fail.
Explicit local discriminators may become JSON Schema `oneOf` when their mappings
cover the same branches. The branch constraints continue to validate the input.

Tool arguments group values under `path`, `query` and `body`. The delegated
grant supplies the organization selector. Delegated trigger updates can disable a trigger or edit a disabled definition.
Send `enabled: false`; for completion triggers, also send
`execution_grant_enabled: false`. Activation remains unavailable until future
runs can recheck the initiating grant.

Delegated creation supports disabled schedules and completion triggers. This
path never issues a webhook key; use the first-party workflow for webhooks.

A mapped JSON success result uses the public response schema unless the tool has
a reviewed result mapping. Saved-query creation and updates return a
`QueryWriteReceipt`. A mapped 204 emits an empty object. Unmapped success
statuses and non-JSON success content block a tool registration. Documented
error statuses remain in the reference. The MCP response carries safe error
codes and messages without raw REST detail.

## Installed interface

The backend serves one `POST /api/mcp` route behind the same HTTPS authority
as its OAuth issuer. Apply the MCP setting to both Core processes. The
backend and frontend each enforce it. See [installation configuration](../CONFIG.md#delegated-mcp).

- Streamable HTTP supports modern 2026-07-28 discovery and per-request metadata.
  For example, send these headers and the JSON body below. Use an access token
  issued by the same installation. After HTTP 401, obtain a valid token before
  retrying.

  - `Authorization: Bearer <access-token>`
  - `Content-Type: application/json`
  - `Accept: application/json, text/event-stream`
  - `MCP-Protocol-Version: 2026-07-28`
  - `Mcp-Method: tools/list`

  ```json
  {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "tools/list",
    "params": {
      "_meta": {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name": "example-client", "version": "1"}
      }
    }
  }
  ```

  For `tools/call`, mirror the tool name in one `Mcp-Name` header. Encode
  names with non-ASCII characters as `=?base64?<encoded UTF-8>?=`. For
  `resources/read`, mirror the exact URI in `Mcp-Name`. Core checks the
  prompt name mirror before rejecting unsupported prompt requests.
  Notifications may omit `Mcp-Method`.
- The 2025-11-25 revision uses `initialize` and `notifications/initialized`. Send
  `MCP-Protocol-Version: 2025-11-25` on requests after `initialize`.
- Send a single JSON-RPC message with JSON content and accept JSON and
  event-stream responses as required by Streamable HTTP. Core returns bounded
  JSON responses. Near the wire size limit, the text block points to the
  complete `structuredContent`. Core uses no protocol sessions, standalone
  streams, subscriptions,
  Tasks, Apps, sampling or elicitation. Use the product's status tools to poll
  asynchronous work by its retained identity and cursor.
- Core accepts up to 64 KiB of request JSON and 256 KiB for the response
  envelope. A single tool's structured result is capped at 96 KiB before the
  backward-compatible text copy. Numeric JSON literals are limited to 1024 bytes,
  with exponents between -1024 and 1024. Each tool definition is capped at
  48 KiB. A catalog page holds up to eight definitions within the response
  budget. The saved-query create and update tools return the query and data
  source slugs as a receipt. Retrieve the definition with `get_query`. If it
  returns `MCP_RESULT_TOO_LARGE`, use the authorized REST query detail endpoint.
  If the server rejects a cursor after the visible catalog changes, restart
  `tools/list` without a cursor.
- ODCS revision creation allows a 2 MiB request envelope for a document up to
  the existing 1 MiB product limit. Creation, revision retrieval and listing,
  inspection, and artifact reads allow 2 MiB plus 8 KiB of structured output
  and an 8 MiB response envelope. For larger inspections, use
  `get_odcs_revision` for the canonical document or the authorized REST
  inspection endpoint for complete coverage. Reduce the limit for large
  revision lists.
- The MCP server identity carries the binary's Go module version when available.
  A development build can report its source revision. Protocol dates and the
  numeric catalog format version are separate from that product identity.

The reviewed inventory in [Core #13](https://github.com/Braidplane/braidplane-core/issues/13)
distinguishes callable operations, browser and callback stages, blocked authority
management and pending mappings. The frontend matrix can describe one local
action per HTTP method and route alongside any referenced OpenAPI operation IDs.
Listing uses the current
installation configuration and the verified grant. Every tool still checks
policy on its concrete resource before execution.

Webhook secret rotation starts with `prepare_pipeline_webhook_secret_rotation`
when the installation has a trusted HTTPS browser origin. Open the returned
link in a signed-in Core browser and confirm the current trigger. Core checks
the trigger and deployed pipeline again at confirmation. The replacement key
appears once in the browser response.

Use `prepare_pipeline_run_recovery` to open a terminal sink failure or a
run that reports worker ownership loss in the Core browser. The browser
requires its own authorization. Core checks retained execution evidence
and any protected environment confirmation when the operator starts recovery.

Snowflake onboarding requires an enabled connector and a configured workload
identity issuer. The tool reads the selected source's saved identity and
returns SQL for the customer administrator to review and run in Snowflake.
This tool allows 768 KiB of structured output and a 1 MiB response.

When the installation and grant expose both run inspection tools, discovery
and legacy initialization describe how to investigate a failed run. Use
`list_pipeline_runs` for the selected project and environment and follow its
cursor to find runs in the requested time window. Use `read_run_progress` for
the selected run and follow its event cursor to find the failed step. Cite the
step and failure category when recorded.

If `list_queries` returns `MCP_RESULT_TOO_LARGE`, retry with a smaller
`query.limit` and keep the other query options. Both `list_queries` and `get_query` cap the structured
result at 96 KiB. If a single definition exceeds the cap, read it through the
authorized REST endpoint `GET /organizations/{slug}/data-sources/{ds_slug}/queries/{query_slug}`.

CI checks both committed MCP reference files before regeneration.
Use `-require-complete` to check the full coverage milestone. The verification
fails while a Core operation still needs an adapter or a delegated policy mapping.

## Workflow skills

[Connect a client](../plugins/README.md) to the same `/api/mcp` endpoint
to get the first-party workflow guides. Core embeds the optional plugin's
`SKILL.md` files at build time. The server never resolves client-supplied
paths or fetches a guide from another host.

Both protocol revisions support `resources/list` and `resources/read`.
`resources/templates/list` returns an empty list. Discovery instructions
pair each available workflow with its `skill://NAME/SKILL.md` URI so a
client can read the Markdown when the user asks about that task.

On 2026-07-28, `server/discover` also advertises the
[MCP Skills extension](https://modelcontextprotocol.io/extensions/skills/overview).
`skills/list` returns the visible manifests. `skills/get` takes `params.uri`
and returns one manifest. Each contains the original frontmatter, file URI,
byte size and SHA-256 digest. The client reads the file via `resources/read`.
Core serves no directories or subscriptions.

The three guides fit on one page. Skill and resource lists reject nonempty
cursors. Discovery, listings and reads use the current grant and installation
on every request. Responses are private and immediately stale. An unknown
or unavailable URI returns `-32602`. No account-only or instance inventory
connection can read a workflow guide.

All three guides require `get_organization`, `list_projects`,
`list_project_environments` and `get_effective_permissions`. Each guide
also requires the following tools.

| Guide | Additional tools |
|---|---|
| `diagnose-run` | `get_pipeline_run` |
| `review-change` | `compare_deployment_candidate` |
| `verify-run` | `get_pipeline_deployment`, `list_data_source_bindings`, `get_query`, `execute_pipeline`, `get_pipeline_run`, `execute_query` |

Visibility never authorizes an operation. Each tool checks permission for
the requested target. The verification guide requires approval for one run
and its saved destination read. A client must stop if it cannot verify
the approved deployment, binding or query.

## Deployment comparison

In both protocol revisions the server can guide clients through inspecting a
candidate. The current grant and installation must expose the comparison tool.
Use it with the candidate spec, then cite the baseline and candidate hashes,
deployment revision, and findings. An unsaved spec can be compared.

When the grant also exposes target preview, pass the saved candidate's hash to
preview its targets. For a first deployment, preview can use the saved hash
directly. Report that there is no deployment only when the preview explicitly
reports it. Cite the preview digest and repeat comparison if the revision changed.

## Local checks

```sh
task generate-api
bash scripts/go-toolchain.sh run ./cmd/mcpcatalog -check
bash scripts/go-toolchain.sh test -short ./api-schema/... ./pkg/publicschema ./cmd/clischema
bash scripts/go-toolchain.sh test -short ./transport/http ./cli/... ./frontend/... ./connector/http
task docs-check
```

The environment creation request and environment result exercise the embedded
source against REST and standalone JSON Schema validators. Synthetic tests
cover union membership, reference isolation and unsupported exports. Regenerate
the server, frontend Go client and projected CLI together with `task generate-api`.
