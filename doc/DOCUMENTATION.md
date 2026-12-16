# Documentation contract

Run `task docs-check` from a checkout or the exact exported source bundle.
CI calls the same `scripts/docs-check.sh` implementation. Python 3.12 and public
locked wheels are required; Git metadata and private tooling are not.

## Writing for users

Lead with what Braidplane does and the task the reader wants to complete. Use
direct instructions, concrete examples and expected results. Include warnings
where they change an action, such as preserving encryption keys or checking a
destination before retrying a write. Keep support and compatibility policies in
their reference guides, and release qualification checklists in engineering
guides. Avoid repeating those policies as disclaimers throughout the README and
tutorials.

## Reviewing reader paths

Use this review for the README and user guides when a reader path or its release
or access rules change. Check the affected instructions even if the prose stayed
the same.

1. **Release claims.** Check the release tag, published assets and support policy
   for the version named. Use a durable link such as GitHub's `/releases/latest`
   for a moving target. Pin version-specific examples and evidence to the exact
   release, source revision or retained bundle.
2. **Entry points.** Open public links in a signed-out session. Follow the
   advertised action through its required sign-in, approval or download steps.
   Make access requirements visible before the reader clicks. Record the date,
   destination and result of live checks in the PR, including where you stopped.
3. **First run.** Walk through changed steps with synthetic inputs from a clean
   setup. Put required tools, accounts, permissions and credentials before the
   first step. Match sample output to the checked run so readers can tell when
   they succeeded.
4. **Language and recovery.** Use the writing rules above. Name one likely
   failure, what the reader will see and a safe next step. Link to the detailed
   reference when troubleshooting needs more context.

Flag the specific line that could mislead a reader and explain what they would
get wrong. Ask for dated evidence when a release, hosted offer or access claim
changes. Reuse an existing deterministic check when it covers the failure.

## Navigation and isolation

`mkdocs.public.yml` serves only `docs-public/`. Every Markdown page there must
appear once in its navigation. Local links and downloads must remain within
that root. Engineering, operator, security and architecture guides live under
`doc/` and appear once in [the engineering index](index.md). Add future ADRs
there too. No ADR directory is currently present in core; private distribution
documentation stays with its owner rather than being copied into this site.

`docker/docs/inventory.json` lists every contextual Markdown file outside those
roots, with a reason for exclusion from site navigation. These files still have
their local links and Markdown anchors checked, including README, CONTRIBUTING,
SECURITY, SUPPORT, CHANGELOG and source-adjacent fixture/contributor guidance.
Missing files, stale exclusions, unclassified Markdown, duplicate navigation
targets and orphaned pages fail validation.

## Generated and archived material

The inventory's ignored directory names cover Git metadata, virtual environments,
dependency trees, caches and build output. They must not contain authored active
documentation. There are no archived documentation exclusions today. Retain
future authored archives with an explicit contextual inventory entry and reason;
do not silently exclude a new active directory. Generated non-Markdown examples,
images and downloads are checked when linked. Source code is not parsed as prose.

## Links and release evidence

The gate renders Markdown with the public site's extensions before checking
inline, reference, image and HTML links. Code examples are not links. Targets
must exist inside the checked source tree; Markdown fragments must match rendered IDs.
The OpenAPI build placeholder uses the same reserved staging URL as MkDocs.
Strict MkDocs warnings also reject missing anchors and unlisted pages.

Keep live reader checks separate from the offline build. An HTTP 200 can be a
sign-in page. Record whether the advertised action was reachable. Remote HTTP
availability, GitHub intake, public downloads and absence of private-access
requirements need the separate post-public acceptance receipt. Verify hosted CI
against the exact source revision and workflow run.

For a release, run this command inside its exact retained source/bundle, including
the entrypoints, changelog and selected version's install/upgrade/recovery inputs.
Keep version instructions in immutable tagged Git content or retained bundles;
never substitute the latest guide for the selected release. Release packaging
must supply those inputs before their independent walkthrough can pass. This
gate cannot establish retention or qualify a distribution that has not shipped.

## Community Core on GitHub Pages

With Python 3.12 and Task installed, build and serve the project locally.

```sh
task docs-pages
python3.12 -m http.server 8000 --bind 127.0.0.1 --directory out/pages
```

Open `http://127.0.0.1:8000/braidplane-core/`. Serving the parent directory
exercises the same project path as GitHub Pages. The absolute OpenAPI link
points to the intended public host. Check the local copy at
`http://127.0.0.1:8000/braidplane-core/api/openapi.yml`.

The Pages config inherits the public navigation and adds a link to the
repository's single-host installation guide. It uses the same locked wheels,
inventory checks and strict build as `task docs-check`. The artifact includes
`api-schema/schema.yml` from the same commit. Pages uses its own canonical
URLs and asks crawlers to skip indexing with `noindex,follow`. This leaves
shared pages on the existing docs domain eligible for search results.
The staging hook suppresses the sitemap. Project-level robots.txt cannot
control crawling at the origin root. Local site search still works.

### Publish and verify

Leave `CORE_PAGES_ENABLED` unset until publication is approved. After approval,
a repository administrator must select **GitHub Actions** in **Settings → Pages**,
leave the custom domain empty, restrict the `github-pages` environment to
`main` and set the Actions repository variable `CORE_PAGES_ENABLED` to `true`.
The next push to `main` builds and publishes the site. No Managed checkout,
credentials, DNS change or release is needed.

1. Match the **Community Core Pages** run to the merged commit. Check the
   deployment URL and confirm the changed content appears under
   `https://braidplane.github.io/braidplane-core/`.
2. Signed out, follow **Install Community Core** and the upgrade link. Search
   for **Settlement Review**, play the walkthrough and reload
   `getting-started/settlement-review/#try-the-local-reconciliation-demo`.
   Check images, the poster, styles and scripts for failed requests.
3. Follow **API → Reference** to the OpenAPI file. Compare it with the
   deployed commit. Inspect a nested page's canonical URL and noindex tag.
   Record the date, run, commit and results on issue #847 before adding the
   verified site link to the README. Keep the inline video and relative links.

### Recover from a failed update

A failed build skips deployment. Confirm the previous page still loads and
inspect the first failing step. Reproduce build failures with `task docs-pages`.
For a deployment failure, check Pages settings and environment approvals.
Retry a transient failure only if the commit is still the tip of `main`.
If a bad update went live, revert it through a reviewed PR and verify the
new deployment. Clearing the variable stops future publications and leaves
the current site in place.
