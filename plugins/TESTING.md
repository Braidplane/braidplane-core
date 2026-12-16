# Braidplane client checks

For setup, [connect your client](README.md) or [install the plugin](INSTALL.md).
These results cover isolated test installations. No released Core and client
combination has passed end-to-end qualification.

## Workflows from the host on 16 December 2026

Codex CLI 0.177.4 and Claude Code 2.1.348 each completed all three
workflows on local Core `88abc70a`. We ran `task dev-https` using the
[#721 loopback setup](../COMMUNITY_BUILD.md#test-mcp-over-loopback-https).
Each client had one Braidplane connection and no local Braidplane plugin or skills.
We started a fresh session for each task with `codex exec --ephemeral` or
`claude -p --no-session-persistence`. Claude used `claude-opus-5-5`.

We gave the models the task, server, scope and approvals. We didn't name
a skill or supply its URI. In all six sessions the model read the matching
`skill://NAME/SKILL.md` resource before calling a Braidplane tool. Each
file matched the 0.1.2 source byte for byte. Both models found
`data-pipelines/dev` and checked the relevant permissions.

| Workflow | What both clients did |
|---|---|
| Diagnose a run | Checked all 11 events for `fixture-07112099faee63ef1306`. The `upsert-inventory` write was confirmed. The `write-unavailable` effect was still in progress and its outcome unknown. Both reported replay blocked and left the run untouched. |
| Review a change | Compared the supplied candidate with revision 1 of `local-inventory`. Both reported the deployed and candidate hashes (starting `cfb70cddebc8` and `d595a6236003`) and flagged removal of `write-unavailable` as breaking. |
| Verify delivery | In a separate organization, checked revision 1 (`4dcba4f7ba11`), the binding, the saved query and permissions before starting once. After success, each checked the binding and query again, then executed `check-261` once. |

Codex started `codex-261-host-v1` and Claude started `claude-261-host-v1`.
After each run we independently read MySQL. The names for `BP261A` and
`BP261B` matched `ALPHA-` and `BETA-` followed by that run's slug.
In two extra preflight sessions, Codex stopped when execution tools were
unavailable and Claude stopped on a revision mismatch. Neither changed
the run list or destination.

We scripted organization consent and limited which tools could run
without a prompt. Diagnosis and comparison used read-only access. For
verification we approved the exact run and a bounded saved SELECT in
advance. We disconnected the test clients and checked that no grants
remained. The models used standard MCP resources. Separate
[HTTP tests](../transport/http/mcp_skills_test.go) cover `skills/list` and
`skills/get`. Native skill menus and interactive consent remain unverified.

## Connection commands on 16 December 2026

We ran the [direct setup commands](README.md#connect-your-client) against
the [#721](https://github.com/Braidplane/braidplane-core/issues/721)
loopback server at `2049ef0c` over `3303ae4b`. Neither client used the plugin.
Both used scripted, read-only organization consent.

- Codex CLI 0.177.4 started OAuth from `codex mcp add`. The client reported
  **Successfully logged in**. A `list_projects` call through the Codex app
  server returned the expected synthetic project, `data-pipelines`.
- Claude Code 2.1.348 reported **Needs authentication** after `claude mcp add`.
  After `claude mcp login braidplane`, it reported **Connected**.
  In a fresh test project, `claude-opus-5-5` called `list_projects` once
  and returned `data-pipelines`. A separate test with a temporary home
  directory failed before the token exchange. Claude reported missing
  OAuth client information. We did not reproduce that failure in the
  signed-in profile.
- Both clients discovered all three 0.1.2 skills copied into their project
  folders. The project listing tests the connection only. We disconnected
  the test grants and confirmed that none remained.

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

From the repository root, build the CLI with the [pinned toolchain](../COMMUNITY_BUILD.md).
The tests use a temporary home and a loopback HTTP double. They execute
the skill command examples against synthetic responses. They do not test
model decisions, provider writes or the deployed API.

```sh
bash scripts/go-toolchain.sh build -o out/braidplane ./cli/cmd/braidplane
python3 -m unittest discover -s plugins -v
```

Follow the [plugin build instructions](INSTALL.md#bundle-the-skills-and-server)
first. Validate the full build against the pinned upstream schemas and
the Claude Code validator. Use the same origin you supplied to the builder.
For the standalone web build, run just the skills check with
`out/bp-web/*-skills.zip`.

```sh
claude plugin validate out/bp-preview/claude/braidplane
python3 -m venv out/validator
out/validator/bin/python -m pip install jsonschema==4.25.1
mkdir -p out/schema
for name in plugin mcp; do
  curl -fsSL "https://agent-plugins.org/schemas/1.0.0/$name.schema.json" -o "out/schema/$name.json"
done
out/validator/bin/python plugins/validate.py --origin https://core.example.test out/schema out/bp-preview/*-portable.zip
out/validator/bin/python plugins/validate.py --skills-only out/schema out/bp-preview/*-skills.zip
```

## Tested clients

We tested these clients on 15–16 December 2026. The packaged workflow
sessions below used 0.1.1. Version 0.1.2 checks query permissions before
starting and repeats the binding and query checks before reading the
destination. We tested the updated examples with the CLI from
`0acc526c` against the loopback fixture and exercised the updated guides
in the [sessions using the host](#workflows-from-the-host-on-16-december-2026).

Core CLI source `3303ae4b` passed the three fixture workflows. Codex CLI
0.177.4 and Claude Code 2.1.348 both installed 0.1.2 from local catalogs
in fresh profiles. We also [removed and reinstalled](INSTALL.md#upgrade)
from 0.1.1 to 0.1.2. Both clients found all three skills. The installed
files matched the generated packages byte for byte. These checks ran
without a live server. An in-place version upgrade remains untested.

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

We installed the plugin in an empty project using [local scope](INSTALL.md#claude-code).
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
