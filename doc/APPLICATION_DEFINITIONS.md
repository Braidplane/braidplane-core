# Application definitions for Core contributors

Use [the v1 Go types](../pkg/application/model.go) and the same compiler for
templates, CLI files, editor drafts and MCP bundles. No route or command
ships with this package. Start with [Vending sales](../pkg/application/testdata/vending.yaml)
for a saved read or [Settlement Review](../pkg/application/testdata/settlement.yaml)
for paired attempts. These small synthetic templates demonstrate bindings.
They omit the full reports from the [product contract](APPLICATIONS_V1.md).

## Load and edit

1. Supply a complete snapshot of one authorized repository revision or a
   manifest-relative bundle. Mark links and non-regular entries with
   `File.Link`. Never follow links when collecting bytes. Reject duplicate
   paths before constructing the map. The compiler has no filesystem or
   provider access. The caller must enforce repository identity, path
   permissions, transport limits and commit consistency.
2. Call `Discover` with the project scan root and every pipeline and contract
   root. It visits manifests in path order and checks project uniqueness.
   For an explicit file or in-memory template use `Open`. Use a manifest
   basename for a bundle and keep the repository prefix outside the bundle.
   Supply only relative ASCII names with letters, digits, underscores,
   dots and hyphens. Each segment must start and end without a dot.
   Paths allow 512 bytes and 12 separators. Each definition allows 32
   referenced files including the manifest, 1 MiB combined and 20 levels
   of YAML or JSON nesting. Use one document per file without aliases,
   anchors, custom tags, merge keys, duplicate properties or null literals.
3. Keep the original source read-only on an open error. For a supported
   draft, inspect `Document.Diagnostics()`. Each issue identifies the owning
   file, indexed field, code and component slug when available. Resolve
   dependencies in declaration order. Reverse the edges for **Used by**.
   Call `Validate` again after edits. Block publication on any issue.
4. Use `Document.Files` to validate and serialize the edited definition.
   It returns all owned files and preserves untouched bytes. Changed files
   retain their format but may lose comments and whitespace. Each section
   uses either inline entries or file references. A page file contains one
   page object. Dataset and metric files wrap lists under their section
   names. With several files for one section, preserve membership and file
   order. Change file boundaries explicitly in source and reopen.
5. Compare `Canonical` JSON and its SHA-256 digest for normalized identity.
   Array order matters. Source digests also cover comments and whitespace.
   Use the longest indexed prefix in `Owners` to locate a field. Reopen
   the complete bundle after saving. Never send source bytes as diagnostics.

## Bind a page

Use Core slugs for application and page metadata and saved resources.
Local identifiers start with a lowercase letter and allow lowercase letters,
digits, underscores and hyphens up to 100 characters. Keep IDs stable when
moving components. Give each component one matching kind block and one
zero-based rectangle in the 12 by 48 grid. Use at most 48 components.
Keep labels and text short and plain. Escape them on display. The compiler
rejects unknown fields, common credential patterns, markup and code syntax.
It cannot establish whether arbitrary prose contains confidential information.

Choose a single saved SQL query or outputs of one capture set and revision.
A capture binds one attempt input or two in From then To order. Give every
input one Filter of the same type. Use string, boolean, integer, category
with explicit choices, date with timezone, or attempt. Never store input
values or rows in the definition. Every dataset needs a visible consumer.
Only Metric and Chart can select rows in a Table on the same dataset.
Use the exact ordered non-null row keys. No joins or chained actions.

Declare field nullability explicitly. Use string, boolean, date or signed
integer. Integers carry a unit and scale zero, or a three-letter uppercase
currency with scale 0–6. Formats are text, boolean, date, number and currency.
Use a numeric field at its key grain or sum with matching units and scale.
Quote the missing policy `"null"` in YAML. Count, distinct_count and
conditional_count use unit count, scale zero and missing policy zero.
Count known values only. Conditional counts require a matching typed
predicate. Write the comparison value as a string. Use eq or ne, plus gt
or lt for integers. A bar chart groups by its single string category.

## Check results

A producer opts in with a separate `ResultSet` parsed by `ParseResultSet`.
Every output needs a unique slug, grain, keys and ordered fields. Bound
the whole set to 1–500 rows and 1–524288 bytes. Call `Compatible` against
each captured binding on both sides. Match the producer, authorized attempt,
policy, applied inputs and metric revision independently before comparing.
A display change alone does not change the required output shape.

At read time call `CheckResults` for the whole capture or `CheckRows` for
a live projection. Supply exact column maps with int64, bool, UTF-8 string,
ISO date string or nil. Reject missing or extra columns, duplicate keys,
unexpected nulls and overflows before releasing any rows. Live projections
allow 1000 rows and 1 MiB. Enforce tighter installation limits and combined
response limits in the reader.
