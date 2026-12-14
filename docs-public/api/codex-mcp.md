# Read a Core project with Codex CLI

Use a direct MCP connection to check a synthetic project from a noninteractive
job. A person signs in and grants access first. The job uses that existing
grant while it is valid. It does not configure unattended credential renewal.

## Connect once

Use Bash, a signed-in Codex CLI and a dedicated test profile with no existing
`braidplane_read` connection. Work in an empty directory outside a repository.
Use an HTTPS installation with `MCP_OAUTH_ENABLED` enabled on both the API and
frontend. Ask the administrator for the public MCP URL and a test organization
where you can read a project named **Codex Verified** with slug `codex-check`.
Keep real customer data out of this exercise.

Replace the example URL with your installation's endpoint. Keep the same URL
and server name throughout the example.

```bash
url=https://core.example.test/api/mcp
codex mcp add braidplane_read --url "$url"
```

If adding the server does not start sign-in, run
`codex mcp login braidplane_read --no-browser` and open the printed URL.
Sign in to Core, select the test organization and choose **Read only**.
Review the client and allowed actions, select **Allow access**, then
**Continue**. Finish the callback as prompted by Codex. Keep authorization
and callback URLs private.

Core consent sets the maximum access for the grant. Core still checks the
user's current permissions on each call. Codex separately decides whether
it can send a tool call without asking a person. Successful login and tool
discovery do not imply that Codex will send the call.

## Run one read

The following Bash commands use the Codex CLI 0.177.4 syntax. Run both in the
same shell. The job supplies the endpoint explicitly because
`--ignore-user-config` skips the profile's server settings while retaining
access to saved login credentials. Use the same Codex home as the login.
The tool list limits this server to `get_project`. It does not limit the
grant to one project.

```bash
job=(codex exec --ignore-user-config --ephemeral --skip-git-repo-check
     --sandbox read-only --json
     -c "mcp_servers.braidplane_read.url=\"$url\""
     -c 'mcp_servers.braidplane_read.enabled_tools=["get_project"]')
prompt='Use only braidplane_read.get_project once with {"path":{"project_slug":"codex-check"}}. Return its slug and name. If the call fails, report the exact error and stop. Do not use any other tool.'

"${job[@]}" "$prompt"
```

With the tested defaults, the completed `mcp_tool_call` item has status
`failed` and reports `MCP tool call cancelled: interactive approval is unavailable in exec mode`.
Codex can initialize the connection and list tools without sending
`tools/call`. Changing Core permissions will not resolve this cancellation.

Approve just this tool on this server for the next invocation.

```bash
"${job[@]}" \
  -c 'mcp_servers.braidplane_read.tools.get_project.approval_mode="approve"' \
  "$prompt"
```

Check the JSON lines locally. Look for an `item.completed` event of type
`mcp_tool_call` with server `braidplane_read`, tool `get_project`, status
`completed` and a successful result containing `codex-check` and `Codex Verified`.
Treat a missing call, a tool error or an unexpected project as a failed job.
The CLI can exit zero even after cancelling a call. Job output can contain
project details, so avoid publishing raw logs.

## Recognize a Core denial

The job above cannot select a write tool. In a separate direct MCP check
with read-only consent, Core rejected `create_project` with `AUTH_FORBIDDEN`.
A subsequent `list_projects` confirmed that the proposed project was absent.
A [tool error](mcp-tools.md) can arrive with HTTP 200 and `isError: true`.
Check the selected organization, grant and project permissions if Core denies
an expected read. Keep the job's approval limited to the read.

## Disconnect

Stop the job. In Core, open **Account security** → **Manage MCP connections**
(`/oauth/mcp/grants`), find the test grant and select **Disconnect**.
Core should reject further calls on that connection. Clear the local login
and remove the test server too.

```bash
codex mcp logout braidplane_read
codex mcp remove braidplane_read
```

## Client test matrix

These are local results from 14 December 2026. The direct connection used a
Core source build on macOS and catalog format 1. Packaged releases, plugin
installs and long-running renewal remain untested here.

| Client and setup | OAuth and protocol | Inspection and approvals | Mutation and browser handoff |
| --- | --- | --- | --- |
| Codex CLI 0.172.0, direct HTTPS to Core `07c042a9` | Login with `--no-browser` succeeded. Offered `2025-06-18`, then used `2025-11-25`. Core disconnect denied the next call. | Default `exec` cancelled before dispatch. Scoped approvals allowed reads. Read-only access allowed `get_project`. | Read-only creation denied. With separate write consent, Codex app-server created and renamed a project. The signed-in source setup URL returned the form. Browser rendering was untested. |
| Codex CLI 0.177.4, direct loopback MCP fixture | Synthetic server, no OAuth or Core connection. Fixture replied with `2025-11-25`. | The two commands above produced a cancellation with no call, then one successful `get_project` call. The fixture used the name `Synthetic Maple`. | Writes, disconnect and handoff untested. |

ChatGPT, Claude Code, Claude Desktop, Cursor and GitHub Copilot in VS Code
were not tested in this exercise.
