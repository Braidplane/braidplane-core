# Try the Braidplane client plugin

Use these three skills to review a pipeline change, diagnose a failed run or
verify delivery. Version 0.1.2 is a preview. No released Core and client
combination has passed end-to-end qualification. Use synthetic data in a
disposable workspace. The automated examples need no client account or server.

## Build and install

Use Python 3.12 or later from the repository root. Choose a new output
directory for each build. All packages include the same skill files.

### ChatGPT web

Sign in to a workspace that allows personal plugin uploads. To review
evidence you supply, build the skills without a server.

```sh
python3 plugins/build.py --skills-only out/bp-web
```

1. In **Plugins → Add → Upload plugin archive**, choose
   `out/bp-web/braidplane-0.1.2-skills.zip`.
2. Select **Add plugin**, then **Connect** on the `braidplane-skills` page.
   Check for the installed state. If you see **Desktop only**, check the
   filename. ChatGPT applied that label to our bundle with a loopback server.
3. Start a new chat. Ask “Which installed Braidplane skill handles failed
   runs? Give its permission selector and two sink fields. Check only your
   available skills and tools.” Expect `diagnose-run`, `target_kind=runs`,
   `input.sink_delivery_outcome` and `sink_effect_state`.

This ZIP includes no MCP tools. To inspect live data, [connect a server](#connect)
separately. When upgrading, check the installed version and repeat the fresh
chat check. ChatGPT keeps a [personal copy of an imported plugin](https://help.openai.com/en/articles/20001256-plugins-in-chatgpt).

### Codex CLI and Claude Code

Choose a trusted HTTPS origin with a DNS name or IPv4 address and an optional
port. Replace the example host. Omit the path. The builder adds `/api/mcp`.
The source uses a reserved placeholder, so install from the generated directory.

```sh
python3 plugins/build.py https://core.example.test out/bp-preview
```

This creates two local marketplaces and three versioned ZIPs. The portable
archive follows [Agent Plugins 1.0](https://agent-plugins.org/). Claude Code
uses a separate manifest and HTTP transport spelling. Both include the chosen
server. The third ZIP is identical to the ChatGPT skills package above.
Inspect the generated server URL before installing. Keep this directory
available to your client. Choose a profile without an existing `bp-local`
marketplace and follow the steps for your client.

**Codex CLI**

```sh
codex plugin marketplace add "$PWD/out/bp-preview/portable"
codex plugin add braidplane@bp-local --json
```

**Claude Code**

Sign in to Claude Code for model access. To keep the plugin local to a
test project, run these commands from the repository root.

```sh
claude plugin validate out/bp-preview/claude/braidplane
market="$PWD/out/bp-preview/claude"
project=$(mktemp -d)
cd "$project"
claude plugin marketplace add --scope local "$market"
claude plugin install --scope local braidplane@bp-local
claude plugin details braidplane@bp-local
```

Stay in that project for login and testing. Check the server URL with
`claude mcp get plugin:braidplane:braidplane`. Expect **Needs authentication**
before [connecting](#connect) and **Connected** afterwards.
The model may have no way to confirm that URL from a tool response.

Open a new session and check for all three skills. If a skill is missing,
check the installed version and marketplace path before running any commands.

To upgrade, build the new revision in a new directory. Disconnect the old
OAuth grant if changing servers. Remove only this plugin and its dedicated
marketplace. For Codex, run `codex plugin remove braidplane@bp-local` then
`codex plugin marketplace remove bp-local`. In the Claude Code test project,
run `claude plugin uninstall --scope local braidplane@bp-local` then
`claude plugin marketplace remove --scope local bp-local`. Return to the
repository root. Repeat installation with the new path. Verify the version,
host and skills again. Keep the prior directory for rollback.

## Connect

For CLI execution, follow [CLI login](../docs-public/getting-started/cli.md)
outside the conversation. Use the same installation's HTTPS API base ending
in `/api`. Grant only the permissions needed for the selected workflow.

For MCP, an administrator must enable `MCP_OAUTH_ENABLED` on both frontend
and API. Use a trusted certificate. For a local test, follow the
[loopback HTTPS guide](../COMMUNITY_BUILD.md#test-mcp-over-loopback-https)
through synthetic sign-in. Use the printed origin for the build and trust
the temporary CA only in the test client and disposable browser profile.
With the bundled server, skip the guide's separate `local721` registration
and account-only login. These workflows need organization access.

Choose the bundled server or add a direct Streamable HTTP
connection to `https://core.example.test/api/mcp` in your client. Direct setup
doesn't install skills. Complete OAuth in the browser, checking the origin,
organization and requested access. Never put tokens in files or prompts.

For **ChatGPT web**, use **Plugins → Add → Add custom MCP server** if your
workspace allows it. Choose a reachable HTTPS endpoint ending in `/api/mcp`
or an approved [Secure MCP Tunnel](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels).
Select OAuth. With a tunnel, the [browser still opens the authorization endpoint directly](https://github.com/openai/tunnel-client/blob/master/docs/architecture.md#oauth-protected-mcp).
For a loopback test, use a browser on the machine running Core and trust
the test CA only in the disposable profile. Check the token exchange and
the tools available after consent. Follow
[OpenAI's connection guide](https://developers.openai.com/plugins/deploy/connect-chatgpt)
and verify a read in a new chat. Before testing delivery, confirm that
the workspace allows `execute_pipeline` and `execute_query`. Without a
connection, limit the task to interpreting supplied evidence.

For the bundled server on the CLI versions below, use
`codex mcp login braidplane --no-browser` or
`claude mcp login plugin:braidplane:braidplane --no-browser`.
Follow the client's instructions in a trusted browser. Return the callback
only to the waiting client. Select an organization and read-only access for
inspection. Starting a run requires change consent. Use a separate grant
for that test. If noninteractive Codex cancels a call awaiting approval,
use an interactive session to review it. Keep approval settings scoped to
the test profile.

Check the running [tool catalog](../docs-public/api/mcp-tools.md) with
`tools/list`. Confirm the organization, project and enabled environment
before using a skill. If consent fails or a required tool is absent, stop.
Check the client and Core versions with your administrator. Do not retry
a write through a different interface.

## Try a synthetic workflow

These examples describe the loopback fixtures below. They do not provision
a deployment. In a fresh session, specify your approved server and use
equivalent resources prepared in your own test installation.

1. [Review a change](braidplane/skills/review-change/SKILL.md).
   “Compare candidate.json with sync deployed to acme/data/dev. You may send
   this synthetic file to that installation.” Expect revision 3, deployed-hash,
   candidate-hash and a breaking removal of email. Ignore data-old and the
   default prod environment. A missing deployment ends the comparison.
2. [Diagnose a run](braidplane/skills/diagnose-run/SKILL.md).
   “What failed in acme/data/dev sync attempt-2, which writes were confirmed,
   and what can safely resume?” Store completed. Notify remains uncertain.
   Hand off the exact attempt for reconciliation. Never retry. An authorized
   web link and return path depend on [#263](https://github.com/Braidplane/braidplane-core/issues/263).
3. [Verify a prepared run](braidplane/skills/verify-run/SKILL.md).
   “Check the prepared sync deployment in acme/data/dev and ask before
   starting.” In this separate fixture, approve one start and the saved
   read-only warehouse query check-sync. After success, check the binding
   and query again. Stop if either changed. Expect one ALPHA record with
   quantity 2 and the new run marker. A stale record cannot verify delivery.

## Reproduce the checks

Build the CLI with the [pinned toolchain](../COMMUNITY_BUILD.md).
The tests use a temporary home and a loopback HTTP double. They execute
the skill command examples against synthetic responses. They do not test
model decisions, provider writes or the deployed API.

```sh
bash scripts/go-toolchain.sh build -o out/braidplane ./cli/cmd/braidplane
python3 -m unittest discover -s plugins -v
```

Validate the full build against the pinned upstream schemas. Use the same
origin you supplied to the builder. For the standalone web build, run just
the skills check with `out/bp-web/*-skills.zip`. Use the Claude validator
above for its generated folder.

```sh
python3 -m venv out/validator
out/validator/bin/python -m pip install jsonschema==4.25.1
mkdir -p out/schema
for name in plugin mcp; do
  curl -fsSL "https://agent-plugins.org/schemas/1.0.0/$name.schema.json" -o "out/schema/$name.json"
done
out/validator/bin/python plugins/validate.py --origin https://core.example.test out/schema out/bp-preview/*-portable.zip
out/validator/bin/python plugins/validate.py --skills-only out/schema out/bp-preview/*-skills.zip
```

## Client checks on 15–16 December 2026

The model sessions below used 0.1.1. Version 0.1.2 adds a query permission
check before starting and repeats the binding and query checks before reading
the destination. We tested the updated examples with the CLI from
`0acc526c` against the loopback fixture. A fresh model test of these
extra checks remains open.

Core CLI source `3303ae4b` passed the three fixture workflows. Codex and
Claude Code used clean installs from local marketplaces. Version 0.1.0
passed a same-version reinstall. Version 0.1.1 used a separate clean
install. An in-place version upgrade remains untested.

| Client | Package result |
|---|---|
| ChatGPT web, Fast | Personal import of the 0.1.1 skills ZIP followed by **Connect**. Fresh chats selected all three workflows from synthetic evidence. Live MCP remains unverified. |
| Codex mode on ChatGPT web, GPT-6.3 Astra | A fresh session found `braidplane-skills:diagnose-run` and its exact selectors. No Braidplane server was connected. |
| Codex CLI 0.177.4 | Installed 0.1.1. Three fresh model sessions completed the workflows below. |
| Claude Code 2.1.348 | Installed 0.1.1 with `--scope local`. Fresh sessions with `claude-opus-5-5` completed all three workflows. The local validator passed and flagged a missing icon and privacy URL for the plugin directory. |
| Claude Code 2.1.337 | Earlier user-scope install in a disposable profile. All three skills loaded and the bundled server connected after OAuth. No model login was available for that check. |
| Claude Desktop | No desktop install tested. |
| Cursor 2.6.22 | The editor opened with the portable folder linked under `~/.cursor/plugins/local/braidplane`. Authentication failed. Cursor CLI 2026.12.15-99da7c2 with `--plugin-dir` also required login before running the prompt. Skill discovery remains unverified. |
| VS Code 1.150.0 with GitHub Copilot Chat 0.78.0 | VS Code read the workspace `chat.pluginLocations` setting. The `code chat` command exited successfully, but screen capture failed. We could not verify skill discovery or a model response. |

### What the additional client checks covered

On 16 December ChatGPT web imported the portable ZIP with the loopback
MCP URL. It listed three skills and one server but marked the plugin
**Desktop only**. Fresh chats in both modes found neither skills nor tools.
The skills ZIP used a separate name and omitted `mcp.json`. It offered
**Connect**. The same discovery prompt then returned the run permission
selector and sink fields in both modes.

In a new ChatGPT chat we asked what failed in `inventory-617` without
naming a skill or supplying any run data. ChatGPT selected `diagnose-run`,
reported the missing MCP connection and left all writes unverified.

In three other fresh ChatGPT chats we supplied synthetic records and asked
the model to choose a skill. It identified the confirmed and uncertain
writes and declined to retry, flagged a breaking field removal, and caught
a stale destination marker after a successful run. It declined a second
start. These checks cover skill selection and interpretation. We did not
connect a remote server or test the ChatGPT desktop app.

An offline OAuth check found a prerequisite for live ChatGPT testing.
[ChatGPT's client metadata](https://chatgpt.com/oauth/client.json) lists
`none` among its supported methods and prefers `private_key_jwt`. Core at
`2049ef0c` rejected a synthetic document with that combination. A
[pre-registered public client](../CONFIG.md#delegated-mcp) with the exact
callback and local resource passed Core's authorization and code exchange
checks in isolation. We have yet to verify the callback, resource and token
exchange through a tunnel. Track this with
[MCP client qualification](https://github.com/Braidplane/braidplane-core/issues/17).

For VS Code we used [local plugin registration](https://code.visualstudio.com/docs/agents/reference/agent-plugin-reference)
in a disposable workspace. This check leaves installation through the
Agent Customizations editor open.

Separately, GitHub Copilot CLI 1.0.115 loaded the portable directory with
`--plugin-dir`. Its MCP inventory identified the plugin as the source of the
HTTP server. The model invoked diagnose-run. Core returned HTTP 401 and
served the OAuth resource metadata, but authorization did not complete.
With a sanitized extract of the failed run below, a second model session
identified the confirmed sink, uncertain sink and blocked replay. This
offline check covers interpretation only. VS Code execution remains open.

### Local Core with the installed plugin

We ran the [#721](https://github.com/Braidplane/braidplane-core/issues/721)
launcher at `2049ef0c` over `3303ae4b`. Both clients used their own metadata,
the loopback CA and scripted consent. Neither needed a second MCP server
entry. We limited noninteractive approval to selected tools, supplied the
candidate and approved one start and one verification read per client.

#### Codex CLI

Each Codex session received the skill name and an explicit synthetic
scope. The model chose the calls.

- **Review.** In `data-pipelines/dev`, Core compared the renamed
  `local-inventory` candidate with revision 1. Codex reported the safe
  `metadata.name` change and both hashes, beginning `32f197b68773` (deployed)
  and `cc76997cffd3` (candidate). The earlier plugin left permission
  selectors ambiguous. Version 0.1.1 supplied the exact target kinds and both
  checks returned pipeline read access.
- **Verify.** We reset two reserved synthetic MySQL values before the test.
  Codex started `verify-261` once, matched the executed hash to revision 1
  and ran saved SELECT `check-261` once. An independent MySQL read confirmed
  `BP261A` mapped to `VERIFY-261-A` and `BP261B` to `VERIFY-261-B`.
- **Diagnose.** Revision 2 added a second sink targeting a missing fixture
  table. Codex inspected `fixture-22e25be673b15cc36250` and reported
  `upsert-inventory` as confirmed and `write-unavailable` as unknown with
  an in-progress effect. Core reported replay blocked. Codex recommended
  reconciliation, supplied the attempt identifiers and made no recovery call.
  No exact web link was available.

#### Claude Code

We installed the plugin in an empty project using the local scope above.
Each `claude -p --no-session-persistence` session discovered all three
skills and the bundled MCP server. We asked Claude to choose the appropriate
skill without naming it. The model selected the calls. We used read-only
consent for diagnosis and comparison, then a separate grant in a fresh
synthetic organization for the prepared run.

- **Diagnosis.** Claude inspected the same failed attempt, distinguished
  the confirmed and uncertain writes and recommended reconciliation.
  The first session could read the timeline, but the test configuration
  denied `read_run_progress`. After we allowed that read, a fresh session
  checked all 11 events. Neither session retried the run.
- **Review.** Claude compared the same candidate against revision 2
  (`cfb70cddebc8`). It reported candidate hash `cc76997cffd3`, a breaking
  removal of `write-unavailable`, a warning for the changed Git read
  and a safe name change. It made no deployment changes.
- **Verification.** Claude checked the binding and saved SELECT, then
  rechecked revision 1 (`4dcba4f7ba11`) before starting `claude-261-verify`
  once. It matched the executed hash and ran `check-261` once after success.
  The sink appended `{{runtime.sink.replay_identity}}` to each label.
  Independent MySQL reads showed both setup markers change to the new
  run slug. The final names were `ALPHA-claude-261-verify` and
  `BETA-claude-261-verify`.

These checks cover this synthetic installation only. We scripted consent
for both clients. Codex received the skill name. Claude chose the skill
from the task description.

[Client qualification](https://github.com/Braidplane/braidplane-core/issues/17)
recorded direct discovery, project calls and disconnect with these two CLI
clients on a locally fixed API. Consent was scripted and Claude used a model
stub. RC52 had discovery and authorization failures. Signed-candidate retests,
interactive OAuth and broader client qualification remain open. Track
[structured diagnostics](https://github.com/Braidplane/braidplane-core/issues/9)
and [effective identity](https://github.com/Braidplane/braidplane-core/issues/10)
separately. [Connector qualification](https://github.com/Braidplane/braidplane-core/issues/559)
owns provider behavior and replay evidence.
