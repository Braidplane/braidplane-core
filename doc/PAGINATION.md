# Core collection pagination

The [public API guide](../docs-public/api/index.md#pagination) describes navigation.
The OpenAPI operation defines any endpoint-specific filters and sort options.
The generated [MCP tool reference](../docs-public/api/mcp-tools.md) lists the
product tools that expose each operation.

Use the shared OpenAPI parameters and `model.ListRequest` for new product
lists. Apply authorization and filter the selected scope before taking a page.
Keep the display sort stable by adding a unique key as the final sort column.
Read one extra row in the requested direction, trim it, then reverse backward
results to restore display order. Use the shared cursor helper to derive next
and previous availability. `has_more` follows `next_cursor`. Use the shared
console navigation for whole-page lists. A hidden or disabled direction has no
matching cursor.

New, collection-specific cursor formats can bind a boundary to its scope and
filters. Legacy cursors remain valid where clients already have them. Timestamp comparisons use the same type as the sort column. Legacy timestamp
columns without a time zone compare against the UTC wall time in the cursor. The scoped
queries, including older ones, always enforce the scope supplied by the
authorized request. Cursor data never authorizes a request. Cursors carry
positions through row deletion or reordering. Restart from the initial page
when a request fails or a refresh is needed. Pages reflect the collection at
the time of each request.

## Collection inventory

| REST collections | Console and CLI consumers | MCP product tools |
| --- | --- | --- |
| Organizations, members, organization and personal invitations, roles, role grants, API keys, personal access tokens | Organization, member, invitation, grants and security screens, selectors, `organization`, `member`, `invitation`, `role`, and `api-key` commands | None |
| Projects, environments, enabled project environments, runtime variables, secret metadata | Project and environment settings and target selectors, `project`, `environment` and their variable and secret commands | Project, environment, runtime variable and secret metadata tools |
| Data sources, data-source references and bindings, saved queries and query executions | Data-source and query lists, environment bindings, Builder selectors, `data-source`, `environment`, and `query` commands | None |
| Pipelines, creation proposals, versions, deployments, trigger definitions, schedule fires, webhook deliveries, runs | Pipeline catalog, creation history, schedules and run histories. The dashboard and pipeline inventory read each environment's complete deployment list in one request. `pipeline version list` and `pipeline deployment list` expose paging flags. | Pipelines, creation proposals, versions, deployments and runs. Trigger and delivery adapters have separate authorization acceptance. |
| Events, security audit events, notifications, notification delivery attempts, alert destinations and policies | Event and notification inboxes, alert settings, `event`, `notification`, and `alert` commands | None |
| Proof receipts, ODCS contracts and revisions | Proof history, contract catalogs and detail panels, `proof` and `contract` commands | None |
| Instance inventory users, organizations, projects, sources, pipelines and deployments | Operator inventory reads | Forward-only inventory tokens specific to those internal REST endpoints |

## Fixed windows and other protocols

- Validation results, drift impact, retention runs and retry diagnostics are
  bounded operational views. A run's progress stream has an event sequence and
  its own continuation rules. A batched alert delivery preview returns a capped
  number per record. Notification delivery attempts provide a pageable history.
- Connector descriptors, the permission catalog and alert policy source
  metadata describe supported capabilities. The console loads each as a
  complete catalog.
- Git branches, GitLab repositories and data-source provider repositories come
  from provider discovery. Google Workspace discovery preserves the provider
  token. Provider paging inside the HTTP connector is tracked separately in
  [Core #191](https://github.com/Braidplane/braidplane-core/issues/191).
- Browser authorization grant management has its own forward `after` token.
  MCP protocol collection methods, including tool discovery, follow the MCP
  protocol. Product list tools reuse the matching OpenAPI query and response.
- Existing bulk settings views read complete scoped inventories for
  Proof configuration and notification connections. These endpoints still scale
  with the workspace. They retain bare JSON arrays consumed by current settings
  screens and clients. Bounded page responses for these two collections need a
  separate compatibility change.
- Data-source filters that depend on resolved connector state or bindings are
  evaluated after the console has collected the source pages. Data-source and
  environment selectors that need all matching options also collect pages
  internally.
- Archived Queries uses the existing `include_deleted` API and filters the
  returned page. A page may contain no archived queries even when the next
  page has some. Clients using `include_deleted` continue to receive
  active and archived queries together.
- The embedded Builder run evidence picker can load older runs and return
  directly to the newest runs. The main run inventory supports both directions.
  ODCS declaration coverage uses local pages within an inspected revision.
