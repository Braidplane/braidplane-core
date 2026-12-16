# OpenSSF OSPS Baseline assessment for v0.6.0-rc.53

**16 December 2026 · Level 1 remains unverified.** This assessment covers all
24 requirements in the [v2026.08.28 checklist](https://baseline.openssf.org/versions/2026-08-28-checklist.md),
the [current published version](https://baseline.openssf.org/) on the assessment date.
We chose Level 1 because Community Core has one named maintainer, accepts
public contributions and has yet to declare a support window for this candidate.
We count public prereleases as releases. We make no conformance claim.

## Evidence boundaries

- **Source** means the [candidate tree](https://github.com/Braidplane/braidplane-core/tree/48c4ccced01c285b7985e8e3f89bf4bab073e1b7)
  at `48c4ccced01c285b7985e8e3f89bf4bab073e1b7`. All file paths below refer to that tree.
- **Release** means `v0.6.0-rc.53` and `v0.6.0-rc.53-linux-arm64`.
  [#156](https://github.com/Braidplane/braidplane-core/issues/156) supplies the
  [verification record](https://github.com/Braidplane/braidplane-core/blob/cfd3aa3835bfb715c258d0936170ce5756a42bd2/doc/CORE_RELEASE_AUTOMATION.md#verification-record-for-v060-rc53)
  and [digest inventory](https://github.com/Braidplane/braidplane-core/blob/cfd3aa3835bfb715c258d0936170ce5756a42bd2/doc/rc53-verification.json)
  for [#562](https://github.com/Braidplane/braidplane-core/issues/562).
  The signing workflow ran at `0fea3ce1a54d8f35e1c10635b15e5ba35fff1251`.
  We reused the December 15 verification of 16 uploads and 12 image manifests.
  We did not repeat signature checks or infer a SLSA level.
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
| OSPS-BR-01.01 | Unverified | .github/workflows/release-labels.yml passes the PR number through the environment and parses API JSON. Trace each workflow's external inputs and retain validation results for each use, including malformed synthetic inputs. |
| OSPS-BR-01.03 | Unverified | ci.yml and release-labels.yml request read access. Actions defaults to read and requires approval for all external contributors. Complete the synthetic fork checks in COMMUNITY_BUILD.md and retain evidence of runner isolation and denial of privileged access. |
| OSPS-BR-03.01 | Unverified | README.md and SUPPORT.md link to GitHub over HTTPS. Inventory all official project URIs and confirm encryption through every redirect. |
| OSPS-BR-03.02 | Unverified | Both GitHub release API responses list eight HTTPS downloads each. The release record pins GHCR manifests by digest. Confirm authenticated TLS through download redirects and registry pulls for both platforms. |
| OSPS-BR-07.01 | Met | Repository settings show GitHub secret scanning push protection enabled. This covers recognized patterns and cannot guarantee a secret-free history. |

### Documentation, licensing and reporting

| Requirement | Decision | Evidence and next check |
| --- | --- | --- |
| OSPS-DO-01.01 | Unverified | mkdocs.public.yml lists UI and CLI tutorials, pipeline specifications and upgrade guidance. Map each basic candidate operation to a working guide and fill any missing steps before accepting coverage. |
| OSPS-DO-02.01 | Met | SUPPORT.md explains where to file a defect, what environment details to include and how to provide a synthetic reproduction. |
| OSPS-LE-02.01 | Met | Core source uses [Apache-2.0](https://opensource.org/license/apache-2-0). doc/RELEASE_RIGHTS.md distinguishes third-party terms and trademarks. |
| OSPS-LE-02.02 | Unverified | The release inventories leave license determinations unresolved and lack separate binary inventories. Reconcile shipped components against notices and confirm eligible terms for each artifact on both platforms. |
| OSPS-LE-03.01 | Met | The candidate root LICENSE contains Apache License 2.0. |
| OSPS-LE-03.02 | Unverified | Both source tags include Core’s LICENSE. Check each shipped license against the released source or accompanying license files and record its location for both platforms, including Edge and PostgreSQL images. |
| OSPS-VM-02.01 | Met | SECURITY.md gives an email address, private GitHub reporting route, triage owner and disclosure process. Contact publication does not establish mailbox delivery or response times. |

### Source and dependencies

| Requirement | Decision | Evidence and next check |
| --- | --- | --- |
| OSPS-QA-01.01 | Met | The [Core repository](https://github.com/Braidplane/braidplane-core) is public. An unauthenticated API read returned the pinned commit. |
| OSPS-QA-01.02 | Met | Public Git history records changes, authors and dates. The [candidate commit](https://github.com/Braidplane/braidplane-core/commit/48c4ccced01c285b7985e8e3f89bf4bab073e1b7) returned author and timestamp metadata. Main rules block force pushes. |
| OSPS-QA-02.01 | Met | Root, tools and fixture go.mod files list Go dependencies. frontend/package.json and bruno/package.json cover JavaScript. requirements-docs.txt and comparison/requirements.txt cover Python. SECURITY.md assigns weekly and pre-release advisory review. This assesses declarations only. |
| OSPS-QA-04.01 | Not applicable | CONTRIBUTING.md identifies this single repository as the canonical Community implementation and CLI. The assessment excludes separately operated services. |
| OSPS-QA-05.01 | Unverified | A candidate Git archive check found no ELF, MZ, WebAssembly or little-endian 64-bit Mach-O headers. Classify remaining formats and generated scripts, then confirm no generated executable artifacts are tracked. |
| OSPS-QA-05.02 | Unverified | Files containing zero bytes in the archive included PNG, JPEG, MP4, ICO and SHA-256 data. Record a review or reproduction method for each binary and confirm reviewers can inspect every change. |

## When to repeat the checks

For another candidate or promotion, pin both source and workflow revisions
again. Repeat the release verification for each platform and match the guides,
licenses and dependency lists to those exact bytes. Recheck affected rows after
changes to GitHub policy, workflows, distribution channels or reporting routes.
Revisit the level when maintainership or adoption changes. Compare the full
checklist again when OpenSSF publishes a new version.
