# Install the optional Braidplane plugin

In Codex or Claude Code, [connect to your Braidplane host](README.md)
to get the tools and guides together. Use this guide if you want to keep
a specific version of the skills locally or your client can't read MCP resources.
Choose one connection per host to avoid duplicate tools.

Preview 0.1.2 includes three skills for comparing changes, diagnosing failures
and verifying delivery. Use synthetic data in a test workspace.
[Check the tested versions](TESTING.md#tested-clients)
before relying on a client.

Run the build commands from the root of this repository with Python 3.12
or later. Use a new output folder each time. If you see `FileExistsError`,
choose another folder and use that path in the remaining steps.

## ChatGPT web

Use this package to interpret evidence you supply. Sign in to a workspace
that allows personal plugin uploads. If you already have the skills ZIP,
skip the build.

```sh
python3 plugins/build.py --skills-only out/bp-web
```

1. In **Plugins → Add → Upload plugin archive**, choose
   `out/bp-web/braidplane-0.1.2-skills.zip`.
2. Select **Add plugin**, then **Connect** on the `braidplane-skills` page.
3. In a new chat, ask “Which installed Braidplane skill helps me investigate
   a failed run?” Look for `diagnose-run`.

If ChatGPT says **Desktop only**, check that the filename ends in
`-skills.zip`. ChatGPT applied that label to our bundle with a local server.

The skills ZIP gives ChatGPT no access to your server.
[Live ChatGPT access](#chatgpt-with-a-server) needs a separate connection
and remains unverified.

## Keep local skills with an existing connection

If you already connected to Braidplane, you can copy the three folders
under `plugins/braidplane/skills/` into your project. Check for name
conflicts first.

| Client | Where to put the folders | Example |
|---|---|---|
| [Codex](https://developers.openai.com/codex/skills/) | `.agents/skills/` | `.agents/skills/diagnose-run/SKILL.md` |
| [Claude Code](https://code.claude.com/docs/en/skills) | `.claude/skills/` | `.claude/skills/diagnose-run/SKILL.md` |

Start a new session and check for `review-change`, `diagnose-run` and
`verify-run`. Local files don't change the permissions on your connection.
To upgrade, replace just these folders with the version you want.

## Bundle the skills and server

Use a fresh client profile without a Braidplane connection or a `bp-local`
marketplace. Sign in to your AI client first. Choose a test installation
with [MCP enabled](../CONFIG.md#delegated-mcp) and a trusted certificate.

Replace `https://core.example.test` with the address you use to open Core.
Use a DNS name or IPv4 address and include the port if needed.
Leave off the path. The builder adds `/api/mcp`.

```sh
python3 plugins/build.py https://core.example.test out/bp-preview
```

This creates a local plugin catalog for each client. Keep the output folder
and follow only the steps for your client. The source manifest contains a
placeholder address, so install from the folder you just built.

The build also creates three ZIPs. The portable ZIP follows
[Agent Plugins 1.0](https://agent-plugins.org/). Claude Code uses its own
manifest. The skills ZIP matches the standalone ChatGPT build.

### Codex CLI

```sh
codex plugin marketplace add "$PWD/out/bp-preview/portable"
codex plugin add braidplane@bp-local --json
codex mcp login braidplane --no-browser
```

### Claude Code

These commands create an empty test project and install the plugin only
there. Stay in that folder for login and testing.

```sh
market="$PWD/out/bp-preview/claude"
cd "$(mktemp -d)"
claude plugin marketplace add --scope local "$market"
claude plugin install --scope local braidplane@bp-local
claude mcp login plugin:braidplane:braidplane --no-browser
```

### Finish sign-in

Open the printed URL in a trusted browser. Verify the server address,
choose your test organization and select **Read only** for inspection.
Return the callback URL only to the waiting client. Never paste it into chat.

Check the server URL with `codex mcp get braidplane` or
`claude mcp get plugin:braidplane:braidplane`. Start a new session and
[check the connection](README.md#check-the-connection). Confirm the three
skills appear. If one is missing, check the installed version and catalog path.

Use a separate grant that permits changes for an approved start. If a
noninteractive Codex session cancels a call awaiting approval, review it in an
interactive session. If a required tool is missing, stop and check the
[tool catalog](../docs-public/api/mcp-tools.md) with your administrator.
Never retry a write through another interface.

## Upgrade

**ChatGPT** keeps a [personal copy of an imported plugin](https://help.openai.com/en/articles/20001256-plugins-in-chatgpt).
Import the new skills ZIP, verify its version and repeat the new chat check.

**Codex and Claude Code** use the folder you built. Build the new version
in a different folder and keep the previous one for rollback. Disconnect
the old OAuth grant if you change servers. Remove only this plugin and its
dedicated catalog with the commands for your client.

For **Codex CLI**, remove the old plugin and catalog from your profile.

```sh
codex plugin remove braidplane@bp-local
codex plugin marketplace remove bp-local
```

Repeat the [Codex install](#codex-cli) from the repository root with the
new build path.

For **Claude Code**, stay in the original test project. Set `market` to the
absolute path of the new build's `claude` folder. Check the path before
removing the old plugin. Skip the initial `mktemp` step.

```sh
market="/path/to/new-build/claude"
claude plugin uninstall --scope local braidplane@bp-local
claude plugin marketplace remove --scope local bp-local
claude plugin marketplace add --scope local "$market"
claude plugin install --scope local braidplane@bp-local
```

For either client, sign in again if needed. Verify the version, host and
skills. Both clients passed the package replacement from 0.1.1 to 0.1.2.
An in-place upgrade remains untested.

## Local HTTPS

Follow the [loopback HTTPS guide](../COMMUNITY_BUILD.md#test-mcp-over-loopback-https)
through synthetic sign-in. Use the printed server address. Trust the temporary
CA only in your disposable browser profile and the test client process.
For Codex, set `CODEX_CA_CERTIFICATE` to the printed CA path in that shell.
For Claude Code, set `NODE_EXTRA_CA_CERTS` to that path.

Skip the guide's separate `local721` registration and account-only login.
Use [direct setup](README.md#connect-your-client) or
[the bundled plugin](#bundle-the-skills-and-server) and select your test
organization during sign-in.

When finished, disconnect the grant in your Braidplane organization.
For a direct connection, run `codex mcp logout braidplane` and
`codex mcp remove braidplane`, or `claude mcp logout braidplane` and
`claude mcp remove braidplane -s local` in the same project. For a bundled
connection, [remove the test plugin](#upgrade). Follow the loopback guide
to stop Core.

## ChatGPT with a server

If your workspace allows it, choose **Plugins → Add → Add custom MCP server**
and select OAuth. Use a reachable HTTPS endpoint ending in `/api/mcp` or
an approved [Secure MCP Tunnel](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels).
With a tunnel, the [browser still opens the authorization endpoint directly](https://github.com/openai/tunnel-client/blob/master/docs/architecture.md#oauth-protected-mcp).
For a loopback test, use a browser on the machine running Core.

Follow [OpenAI's connection guide](https://developers.openai.com/plugins/deploy/connect-chatgpt)
and verify a read in a new chat. Before testing delivery, confirm that
the workspace allows `execute_pipeline` and `execute_query`. See the
[remaining OAuth checks](TESTING.md#what-the-additional-client-checks-covered).

## Using the Braidplane CLI

The workflow files also include examples for the standalone Braidplane CLI.
Follow [CLI login](../docs-public/getting-started/cli.md) outside the
conversation. Use your installation's HTTPS API base ending in `/api`.
