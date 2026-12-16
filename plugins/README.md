# Connect Codex or Claude Code to Braidplane

Connect your client directly to Braidplane over MCP. You need the server
address and a browser to sign in. The [plugin](INSTALL.md) is optional.

Using ChatGPT? [Try the skills with sample data](INSTALL.md#chatgpt-web).

## Connect your client

Sign in to your AI client. Use a test installation with
[MCP enabled](../CONFIG.md#delegated-mcp) and a synthetic organization
you can read. MCP is off by default while
[client testing](TESTING.md) continues. If you run Core on your machine,
[set up local HTTPS first](INSTALL.md#local-https).

If you already connected this server, [check the connection](#check-the-connection).
Otherwise, use the commands for your client. Replace `core.example.test` with
your Braidplane host, including the port if needed. Keep `/api/mcp`.

**[Codex CLI](https://developers.openai.com/codex/mcp/)** adds the server to
your profile and starts sign-in when it detects OAuth.

```sh
codex mcp add braidplane --url https://core.example.test/api/mcp
```

If sign-in doesn't start, run `codex mcp login braidplane`.

**[Claude Code](https://code.claude.com/docs/en/mcp)** saves the connection for
the current project. Run both commands from the folder where you use Claude.

```sh
claude mcp add --transport http braidplane https://core.example.test/api/mcp
claude mcp login braidplane
```

In the browser, check the server address, choose your test organization
and select **Read only**. Keep credentials and sign-in links out of chat.

## Check the connection

Try this read-only request in a fresh session.

> Use Braidplane to list up to five projects I can access. Show their slugs.
> Don't change anything.

Check the result against the projects you see in Braidplane. If the client
can't list projects, check the URL with `codex mcp get braidplane` or
`claude mcp get braidplane`. If you see **Needs authentication**, sign in
again and choose your organization. An account-only grant cannot list projects.

## Add workflow skills if you want them

A skill tells the client how to carry out a task using your existing connection.

- [Review a change](braidplane/skills/review-change/SKILL.md) against the deployed revision.
- [Diagnose a failed run](braidplane/skills/diagnose-run/SKILL.md) and identify which writes need reconciliation.
- [Verify a run](braidplane/skills/verify-run/SKILL.md) with an approved start and a separate destination read. This requires a separate grant that allows changes.

Copy the three folders under `plugins/braidplane/skills/` in this repository
to the skills folder in your project. Check for name conflicts first.

| Client | Where to put the folders | Example file after copying |
|---|---|---|
| [Codex](https://developers.openai.com/codex/skills/) | `.agents/skills/` | `.agents/skills/diagnose-run/SKILL.md` |
| [Claude Code](https://code.claude.com/docs/en/skills) | `.claude/skills/` | `.claude/skills/diagnose-run/SKILL.md` |

Start a new session and check for `review-change`, `diagnose-run` and `verify-run`.

If you want to install the skills and server together in a fresh client,
[build the optional plugin](INSTALL.md). See the [synthetic examples](TESTING.md#try-a-synthetic-workflow)
for prompts and expected results.
