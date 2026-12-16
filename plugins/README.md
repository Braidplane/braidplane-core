# Connect Codex or Claude Code to Braidplane

Connect to your Braidplane host, sign in and ask about a pipeline.
The host provides the tools and workflow guides over MCP. You can use
them without installing a plugin, copying files or setting up the Braidplane CLI.

## Connect your client

Sign in to your AI client. You'll need a browser and access to a test
organization with synthetic data. Use a Core build that serves workflow
guides and has [MCP enabled](../CONFIG.md#delegated-mcp). MCP is off by
default during [client testing](TESTING.md). For a local server,
[set up HTTPS first](INSTALL.md#local-https).

If you already connected this server, [check the connection](#check-the-connection).
Otherwise, use the commands for your client. Replace `core.example.test` with
your Braidplane host, including the port if needed. Keep `/api/mcp`.

**[Codex CLI](https://developers.openai.com/codex/mcp/)**

```sh
codex mcp add braidplane --url https://core.example.test/api/mcp
```

If sign-in doesn't start, run `codex mcp login braidplane`.

**[Claude Code](https://code.claude.com/docs/en/mcp)**

Run both commands from the folder where you use Claude.

```sh
claude mcp add --transport http braidplane https://core.example.test/api/mcp
claude mcp login braidplane
```

In the browser, check the server address, choose your test organization
and select **Read only** to start. An account-only connection can't list
projects. Keep credentials and sign-in links out of chat.

## Check the connection

Try this read-only request in a fresh session.

> Use Braidplane to list up to five projects I can access. Show their slugs.
> Don't change anything.

Check the result against the projects you see in Braidplane. If the client
can't list projects, check the URL with `codex mcp get braidplane` or
`claude mcp get braidplane`. If you see **Needs authentication**, sign in
again and choose your organization.

## Ask about a pipeline

Use the names from your test organization in place of these examples.
Your client can read the relevant guide even if it shows no slash commands.

- **[Diagnose a run](braidplane/skills/diagnose-run/SKILL.md)**. “Why did
  run `attempt-2` of `sync` fail in `acme/data/dev`? Which writes were
  confirmed? Don't retry.” Expect the failed step and any writes that
  still need a destination check.
- **[Review a change](braidplane/skills/review-change/SKILL.md)**. “Compare
  `candidate.json` with `sync` deployed to `acme/data/dev`. You may send
  this synthetic file to my Braidplane server for comparison only.”
  Check the deployment revision, both hashes and the impact of the change.

### Run a prepared integration

For [delivery verification](braidplane/skills/verify-run/SKILL.md), use a
test organization where you can start runs and execute a saved read-only
query against the destination. Sign in again and select **Read and make
changes** only if you intend to grant that access. Start a fresh session.

> Check the prepared `sync` deployment in `acme/data/dev`. Ask me before
> starting one run and checking the destination with `check-sync`.

Confirm the revision, a fresh run identifier, expected writes and the
exact verification query. A successful run alone doesn't prove delivery.
The client should report whether the destination matches the expected records.

## If a guide is missing

Ask the client to list Braidplane's MCP resources. With a read-only
organization connection, look for `diagnose-run` and `review-change`.
If the client lists a guide but skips it, ask it to read the resource
first, for example `skill://diagnose-run/SKILL.md` for a failed run.
Core only offers a guide when your connection includes all its required tools.
After a server upgrade or a permission change, reconnect and start a fresh session.

If your client can't read MCP resources, [install the optional plugin](INSTALL.md)
to keep a local copy of the skills. For ChatGPT web,
[try the skills with sample data](INSTALL.md#chatgpt-web).
