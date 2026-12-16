# OpenSSF OSPS Baseline assessment for v0.6.0-rc.53

**16 December 2026 · Level 1 is not met.** This assessment covers all
24 requirements in the [v2026.08.28 checklist](https://baseline.openssf.org/versions/2026-08-28-checklist.md),
the [current published version](https://baseline.openssf.org/) on the assessment date.
We chose Level 1 because Community Core has one named maintainer, accepts
public contributions and has yet to declare a support window for this candidate.
We count public prereleases as releases. Of 24 requirements, 19 are met, two are unmet, two remain unverified and
one does not apply. We make no conformance claim.

## Evidence boundaries

- **Source** means the [candidate tree](https://github.com/Braidplane/braidplane-core/tree/48c4ccced01c285b7985e8e3f89bf4bab073e1b7)
  at `48c4ccced01c285b7985e8e3f89bf4bab073e1b7`. All file paths below refer to that tree.
- **Release** means `v0.6.0-rc.53` and `v0.6.0-rc.53-linux-arm64`.
  [#156](https://github.com/Braidplane/braidplane-core/issues/156) supplies the
  [verification record](https://github.com/Braidplane/braidplane-core/blob/cfd3aa3835bfb715c258d0936170ce5756a42bd2/doc/CORE_RELEASE_AUTOMATION.md#verification-record-for-v060-rc53)
  and [digest inventory](https://github.com/Braidplane/braidplane-core/blob/cfd3aa3835bfb715c258d0936170ce5756a42bd2/doc/rc53-verification.json)
  for [#562](https://github.com/Braidplane/braidplane-core/issues/562).
  The signing workflow ran at `0fea3ce1a54d8f35e1c10635b15e5ba35fff1251`.
  We reused the December 15 provenance checks. We rechecked the hashes of
  16 uploads and 12 image manifests and verified all 12 SPDX attestations
  again. We draw no conclusion about SLSA levels.
- **Settings** means a December 16 GitHub REST read of organization defaults,
  repository features, effective rules for main, the active branch ruleset,
  Actions workflow permissions and fork approval policy. These observations
  cannot establish historical enforcement when the candidate was built.

## Level 1 decisions

**Met** means the cited evidence supports the requirement within this scope.
**Unmet** requires contrary evidence. **Unverified** means evidence is incomplete.
**Not applicable** means the condition does not arise. The Core maintainer owns
each open check below under [#154](https://github.com/Braidplane/braidplane-core/issues/154).
Keep sensitive evidence private under [the security policy](../SECURITY.md).

### Access and changes

| Requirement | Decision | Evidence and next check |
| --- | --- | --- |
| OSPS-AC-01.01 | Met | Organization settings require two-factor authentication for access by members and collaborators. |
| OSPS-AC-02.01 | Met | Organization base access is read-only. Higher repository rights require an explicit grant. |
| OSPS-AC-03.01 | Met | The active main ruleset requires a pull request and lists no bypass actors. This establishes a PR requirement only. Independent approval is a separate question. |
| OSPS-AC-03.02 | Met | The effective deletion rule blocks deletion of main, which is stricter than confirmation. |
| OSPS-GV-02.01 | Met | Public Issues is enabled. SUPPORT.md directs questions and proposals there. This assessment's issue is one example. |
| OSPS-GV-03.01 | Met | CONTRIBUTING.md explains proposals, forks, checks, review, feedback and who accepts changes. |

### Build and distribution

| Requirement | Decision | Evidence and next check |
| --- | --- | --- |
| OSPS-BR-01.01 | Met | The five workflows constrain metadata by type, context and validation. See [CI metadata](#ci-metadata). |
| OSPS-BR-01.03 | Unverified | ci.yml and release-labels.yml request read access. Actions defaults to read and requires approval for all external contributors. Complete the synthetic fork checks in COMMUNITY_BUILD.md and retain evidence of runner isolation and denial of privileged access. [Track #951](https://github.com/Braidplane/braidplane-core/issues/951). |
| OSPS-BR-03.01 | Met | The published Core web channels use HTTPS. The [channel checks](#channel-checks) distinguish transport from page availability. |
| OSPS-BR-03.02 | Met | GitHub downloads and GHCR manifests matched the pinned digests over authenticated channels. See [channel checks](#channel-checks). |
| OSPS-BR-07.01 | Met | Repository settings show GitHub secret scanning push protection enabled. This covers recognized patterns and cannot guarantee a secret-free history. |

### Documentation, licensing and reporting

| Requirement | Decision | Evidence and next check |
| --- | --- | --- |
| OSPS-DO-01.01 | Met | The tagged guides cover the basic workflows advertised in the candidate README. See the [guide map](#guide-map). |
| OSPS-DO-02.01 | Met | SUPPORT.md explains where to file a defect, what environment details to include and how to provide a synthetic reproduction. |
| OSPS-LE-02.01 | Met | Core source uses [Apache-2.0](https://opensource.org/license/apache-2-0). doc/RELEASE_RIGHTS.md distinguishes third-party terms and trademarks. |
| OSPS-LE-02.02 | Unverified | Core, Caddy and PostgreSQL have eligible upstream terms. The [release license checks](#release-license-checks) leave bundled components unresolved. Match remaining terms to the shipped versions and record an OSI or FSF basis for each image on both platforms. [Track #950](https://github.com/Braidplane/braidplane-core/issues/950). |
| OSPS-LE-03.01 | Met | The candidate root LICENSE contains Apache License 2.0. |
| OSPS-LE-03.02 | Unmet | Neither platform supplies the PostgreSQL server license in the [required locations](#release-license-checks). Include the matching upstream COPYRIGHT in the released source or a LICENSE directory alongside the assets. Verify the text and location in both replacement bundles and review the remaining notices. [Track #949](https://github.com/Braidplane/braidplane-core/issues/949). |
| OSPS-VM-02.01 | Met | SECURITY.md gives an email address, private GitHub reporting route, triage owner and disclosure process. Contact publication does not establish mailbox delivery or response times. |

### Source and dependencies

| Requirement | Decision | Evidence and next check |
| --- | --- | --- |
| OSPS-QA-01.01 | Met | The [Core repository](https://github.com/Braidplane/braidplane-core) is public. An unauthenticated API read returned the pinned commit. |
| OSPS-QA-01.02 | Met | Public Git history records changes, authors and dates. The [candidate commit](https://github.com/Braidplane/braidplane-core/commit/48c4ccced01c285b7985e8e3f89bf4bab073e1b7) returned author and timestamp metadata. Main rules block force pushes. |
| OSPS-QA-02.01 | Met | Root, tools and fixture go.mod files list Go dependencies. frontend/package.json and bruno/package.json cover package-managed JavaScript. THIRD_PARTY_NOTICES.txt lists vendored htmx 2.0.11 and daisyUI 5.5.19 license files. requirements-docs.txt and comparison/requirements.txt cover Python. SECURITY.md assigns weekly and pre-release advisory review. This assesses declarations only. |
| OSPS-QA-04.01 | Not applicable | CONTRIBUTING.md identifies this single repository as the canonical Community implementation and CLI. The assessment excludes separately operated services. |
| OSPS-QA-05.01 | Unmet | Core tracks and runs a generated browser script. Replace it with reviewed source or generate it during the build. Repeat the [file inventory](#file-inventory) and confirm the UI loads the intended asset without committing generated executable output. [Track #948](https://github.com/Braidplane/braidplane-core/issues/948). |
| OSPS-QA-05.02 | Met | The [file inventory](#file-inventory) found ordinary media and one documented, reproducible data file. No opaque binary program or library was found. |

## Candidate checks on 16 December 2026

### CI metadata

We reviewed the five files in [.github/workflows](https://github.com/Braidplane/braidplane-core/tree/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/.github/workflows)
and the two local actions. The workflow files match the signing revision.

| Workflow | How the candidate handles external values |
| --- | --- |
| ci.yml | Dispatch options are booleans. The local actions use flags for cache and cleanup decisions. The PR number or ref groups concurrent runs. It does not become a shell command. |
| release-labels.yml | The GitHub PR number passes through a quoted environment variable. The workflow parses JSON and calls classified in scripts/prepare_core_release.py, which requires one known classification and single-line titles for release notes. |
| core-release-plan.yml | The workflow checks the repository, main push and successful outcome. scripts/admit_core_ci.py checks the SHA, numeric run and attempt, required results and main ancestry before planning. |
| core-release.yml | Dispatch values pass as quoted arguments. CI admission precedes the build. scripts/build_core_candidate.py checks the version against the plan and the platform and image references against ci/core-release.json. |
| core-release-promote.yml | scripts/promote_core_release.py accepts a pre-v1 candidate identifier and either supported Linux platform. It checks the workflow context and verifies the candidate before promotion. |

On an export of the source commit, `bash scripts/go-toolchain.sh test -short ./ci`
passed. Python 3.12 ran 67 passing unittest cases in the scripts modules
`test_prepare_core_release`, `test_admit_core_ci`, `test_build_core_candidate`,
`test_promote_core_release` and `test_core_release_version`. They include conflicting
labels, wrong CI identities and invalid promotion inputs. Five additional synthetic
title checks rejected empty, whitespace-only, LF, CR and null values for a patch.
These checks did not dispatch releases or exercise external fork permissions.

### Channel checks

We inventoried Core entry points in README.md, CONTRIBUTING.md, SUPPORT.md,
SECURITY.md, COMMUNITY_BUILD.md, the issue templates, installer guide and public
guides. We counted official web destinations, excluding local services,
operator examples and third-party references.

- We requested the GitHub repository, Issues and issue chooser, pull requests,
  private reporting form, CI workflow, contribution, support and security pages,
  releases, latest release, both candidate tags and the Settlement Review recipe
  in Braidplane/examples. We also checked the docs.braidplane.com root, sitemap
  and Settlement Review path. Curl required HTTPS on every hop with certificate
  verification. Sign-in redirects establish transport only.
- The [hosted guide](https://docs.braidplane.com/getting-started/settlement-review/)
  returned HTTP 404 twice over HTTPS. The [tagged guide](https://github.com/Braidplane/braidplane-core/blob/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/docs-public/getting-started/settlement-review/index.md)
  remains available in source. Recheck the public path after the docs site updates.
- For each tag we fetched all eight files from GitHub Releases with
  `curl -q -fsSL --proto '=https' --proto-redir '=https'`. Each redirected once
  to release-assets.githubusercontent.com. All 16 SHA-256 values matched the
  release inventory. The GitHub source archive for the unsuffixed tag also passed the
  HTTPS redirect check.
- For each pinned GHCR digest we ran `docker buildx imagetools inspect --raw`
  with the image reference. All 12 raw manifest hashes matched across AMD64 and
  ARM64. The separate license check below covers the layers.

### Release license checks

We used the [OpenSSF release asset criteria](https://baseline.openssf.org/versions/2026-08-28#osps-le-0202)
for the installation bundles and the six images per platform. We included
software that ships inside the images because Core's [NOTICE](https://github.com/Braidplane/braidplane-core/blob/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/NOTICE)
preserves third-party terms. These findings concern rc.53 only. They do not
establish legal compliance or a license violation.

We matched all 16 uploads and 12 image manifests to the #156 pins. For each
manifest we checked the configuration and compressed layer sizes and SHA-256
digests, then read the layers in order, applying replacements and deletions.
Each platform had 70 layer references. We did not run any image.

We used `scripts.verify_core_attestation` with the pinned signer and run
identities to verify all 12 SPDX attestations again. Each subject matched
the expected image name and digest. The counts agree with the
[#156 SPDX table](https://github.com/Braidplane/braidplane-core/blob/cfd3aa3835bfb715c258d0936170ce5756a42bd2/doc/CORE_RELEASE_AUTOMATION.md#spdx-findings).
Of 1,818 package entries, 1,432 reported `NOASSERTION` for the declared license
and 1,780 for the concluded license. Repeated entries count separately.

#### What recipients get

Both installers have root LICENSE and NOTICE files identical to the tagged
source. In the table, image paths are relative to `/usr/share/licenses/braidplane/`
unless absolute. The findings apply to both AMD64 and ARM64.

| Images | Evidence in the final filesystems |
| --- | --- |
| Backend, frontend, migrate and CLI | LICENSE, NOTICE, THIRD_PARTY_NOTICES.txt, SOURCE_AVAILABILITY.txt and MPL_SOURCES.sha256 matched the tagged files byte for byte. All ten source ZIPs under sources/ matched the published hashes in each image. |
| Edge | caddy.LICENSE matched Core's Apache-2.0 text. The image also supplied klauspost-compress.LICENSE, golang-x-net.LICENSE and caddy.buildinfo. All 147 dependency names and versions in the build record matched SPDX after applying its two replacements. |
| PostgreSQL | Both inventories identify PostgreSQL 18.7. Neither image contained a standalone server license file. The license text embedded in `/usr/local/bin/psql` matched the [18.7 COPYRIGHT](https://github.com/postgres/postgres/blob/REL_18_7/COPYRIGHT) after substituting 2025 for the upstream ending year of 2026. |

#### Eligibility and delivery decisions

[Apache-2.0](https://opensource.org/license/apache-2-0) and the
[PostgreSQL License](https://opensource.org/license/postgresql) are OSI-approved.
For the four Core images we compared distinct SPDX Go package names and versions
with headings in THIRD_PARTY_NOTICES.txt. Excluding Core and the Go standard
library, all matched. The backend had 188 matches on AMD64 and 187 on ARM64.
Frontend had 78, migrate 61 and CLI 64 on each platform.

A name and version match locates a notice. It does not resolve every license.
For example, the Edge inventories split the mailcap declaration into
`LicenseRef-Domain` and `LicenseRef-Public`. Both extracted texts say
`NOASSERTION`. Review the actual package terms, including inherited OS packages
and Caddy dependencies, against the [release rights checklist](RELEASE_RIGHTS.md).
An unresolved scanner entry alone is no evidence of an ineligible license.

For [license delivery](https://baseline.openssf.org/versions/2026-08-28#osps-le-0302),
we checked the tagged source, downloads and image contents for license files,
PostgreSQL attribution and grant text. The PostgreSQL passage in the source
notices covers data used by `github.com/jackc/pgerrcode` through 2019.
It does not identify the distributed server. The text inside the client
binary falls outside the specified source or accompanying license files.
That missing location is enough to fail this check independently of the
remaining eligibility review.

### Guide map

We used the candidate README's “What you can do” list and its UI, CLI and API
entry points to define basic use. Paths below are relative to
[docs-public](https://github.com/Braidplane/braidplane-core/tree/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/docs-public)
unless marked otherwise.

| Task | Where the candidate explains it |
| --- | --- |
| Start locally, sign in and upgrade | Repository README.md and COMMUNITY_BUILD.md cover local setup. upgrade-v0.6.md covers backup, verification and recovery. |
| Connect a system, save and run a query | connectors/connect-a-system.md and getting-started/first-result.md cover setup, verification, failed connections and cleanup. |
| Authenticate and automate a read | getting-started/cli.md and getting-started/first-result-cli.md cover CLI setup and execution. api/index.md covers authentication, requests and errors. api/authorization-migration.md covers grants. |
| Define contracts, bind environments and deploy from Git | getting-started/pipeline-specifications.md describes contracts and schedules. Steps 2–3 of getting-started/first-pipeline.md cover Git, binding, validation and deployment. |
| Inspect results, diagnose failures and review changes | Steps 4–7 of the same walkthrough cover destination checks, run inspection and recovery. getting-started/proof.md explains receipts and Git results. |

The exact source export passed `task docs-check`, including eight tests,
local links, navigation and strict site generation. This decision covers guide
content. It does not certify the hosted site, runtime or connector behavior.

### File inventory

We compared the recursive Git tree with a source export. Of 4,242 files,
4,207 decoded as UTF-8 without zero bytes. Only scripts/go-toolchain.sh and
scripts/migrate.sh had executable mode. Both are shell source. File mode alone
misses browser code.

[head.templ](https://github.com/Braidplane/braidplane-core/blob/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/frontend/views/head.templ)
loads `frontend/assets/vendor/htmx-2.0.11.min.js`. Its SHA-256 matches
[the published package file](https://cdn.jsdelivr.net/npm/htmx.org@2.0.11/dist/htmx.min.js)
at `d6fdc75f204e6bdefa99b69bf1e6d4ac69b8a364f77929f45c13476b4000f717`.
The [upstream build](https://github.com/bigskysoftware/htmx/blob/v2.0.11/scripts/dist.sh)
generates it with UglifyJS. We count this ready-to-run browser output as a
generated executable even though Git stores it as text. The Baseline does
not explicitly name minified JavaScript.

The [Baseline guidance](https://baseline.openssf.org/versions/2026-08-28#osps-qa-0502)
excludes ordinary media from the binary review requirement. That accounts for
29 PNGs, two JPEGs, two MP4s and one ICO. The remaining file,
`pkg/passwordpolicy/common-passwords.sha256`, contains 3,000 sorted, distinct
32-byte values. Its 96,000 bytes matched the SHA-256 recorded in
[DATA_SOURCE.txt](https://github.com/Braidplane/braidplane-core/blob/48c4ccced01c285b7985e8e3f89bf4bab073e1b7/pkg/passwordpolicy/DATA_SOURCE.txt),
which pins the input and describes regeneration. We checked structure and the
output digest without rebuilding the list.

## When to repeat the checks

For another candidate or promotion, pin both source and workflow revisions
again. Repeat the release verification for each platform and match the guides,
licenses and dependency lists to those exact bytes. Recheck affected rows after
changes to GitHub policy, workflows, distribution channels or reporting routes.
Revisit the level when maintainership or adoption changes. Compare the full
checklist again when OpenSSF publishes a new version.
