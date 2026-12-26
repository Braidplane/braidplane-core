# Changelog

## Unreleased

- Allow transform inputs to declare an explicit `nonempty` expectation so a
  successful zero-row lookup fails before joins and downstream sinks with the
  distinct `transform_input_empty` reason code, while empty inputs remain valid
  by default.
- **Breaking change:** `braidplane data-source capabilities` removes
  `connectors[].support_level` from JSON and YAML. Use
  `connectors[].maturity.level` for Beta, Preview or Supported. Operator-installed
  connectors can omit the level when Core has no qualification record. Go
  callers can read catalog maturity through `Descriptor.Maturity()`.

- Go consumers should import connector adapters from
  `github.com/Braidplane/braidplane-core/connector` and its subpackages.
  Neutral connector contracts remain under `pkg/connector` and `pkg/sinkbinding`.

- Prepare release candidates automatically after successful main CI, with
  label-selected versions and generated notes bound to the exact artifacts.
- Publish v0 release candidates as GitHub prereleases and explicitly promote a
  verified candidate to stable, including cumulative breaking-change notes.
- Automate reviewed pre-v1 release selection and changelog preparation, bind
  immutable source/artifact identities, and verify every signed release subject
  before marking publication complete.

- Bound spreadsheet expansion during reads and schema inference, including
  sparse worksheets and repeated shared-string copies.
- Bound OpenAPI reference expansion, schema summaries and generated query drafts
  before retaining their output.
- Enforce Snowflake row and response budgets while collecting results, and omit
  rows from results that exceed the response limit.
- Keep upstream MySQL column names out of generated JSON-path literals.
- Interrupt established FTP operations when their caller cancels or times out.
- Bound BigQuery pagination and row expansion before retaining results.
- Withhold reflected HTTP credentials for every authentication mode, including
  JSON and YAML OpenAPI responses and normalized non-file response text.
- Reject Git administration paths in repository file operations and schema discovery.
- Require pipeline execution permission to create or update schedule and webhook
  trigger definitions, including disabled definitions.
- Use the installation's `/api` base in Community API and CLI examples, and
  correct connector and operating guidance.
- Simplify Community support guidance and remove commercial planning.
- Remove billing addresses from Community user profiles and the public API.
- Declare protected API authentication, public sign-in exceptions and signed
  pipeline webhook authentication in OpenAPI and generated clients.
- Publish the [Alpha API contract](docs-public/api/alpha.md),
  including matching application/CLI versions, migration limits and execution retries.
- Remove private tracker references from source, documentation and synthetic fixture names.
