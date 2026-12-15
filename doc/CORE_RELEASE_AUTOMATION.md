# Core release versioning and recovery

The normal flow is:

**Merge reviewed, labeled change → successful main CI → version and notes →
built candidate → verified GitHub prerelease → explicit stable promotion.**

There is no release-plan PR or version-only source commit. Generated metadata
stays outside the clean checkout and is bound to the exact candidate. All
eligible `v0` candidates publish automatically as prereleases. An explicit
promotion dispatch authorizes each stable release.
Only pre-v1 versions are supported by the current version-selection policy.

## Reviewer labels and automatic candidates

When opening or updating a PR, apply exactly one classification label and read
it back from GitHub before handoff. Contributors without label permissions state
the required classification for a maintainer to apply. Preserve an existing
reviewed choice; the reviewer confirms classification before merge.

| Label | Version choice |
|---|---|
| `release:patch` | Compatible bug or performance fix; next patch |
| `release:minor` | New feature; next minor, patch reset to zero |
| `release:breaking` | Incompatible change; minor bump and explicit breaking-change notes |
| `release:none` | Docs, tests, CI or tooling without a distributed behavior change |

Add `release:security` only for a disclosure-approved expedited security release.
It marks the notes and records the preceding version as superseded. Review
compatibility across API, CLI, configuration, connectors and installation/migration
contracts. Breaking changes are normal during v0 development and are marked
**Breaking change** in release notes; they follow the same candidate and
promotion path as other changes. Labels declare compatibility review; the tool does not
infer it.
Missing, conflicting or unsupported labels stop preparation until corrected.
The separate `PR release classification` workflow checks current GitHub labels
when a PR opens, reopens, receives commits, or gains or loses a label. It reuses
the release planner's classification rules without rerunning product CI on label
edits. Configure its `Release labels` check as required in the main branch
ruleset to block merges with invalid classifications. This workflow does not
verify disclosure approval for `release:security`; that remains a reviewer decision.
After fixing labels, rerun the failed automatic preparation run; there is no
need to rerun successful product CI just to select a release.

`core-release-plan.yml` listens for completed Community core CI runs. It accepts
only successful **push-to-main** CI for a source commit still reachable from
the canonical repository's live `main`. It checks the full required job
inventory through `scripts.admit_core_ci`. It checks out
trusted main code with read-only contents/PR access and Actions write only to
dispatch the existing `core-release.yml`; it cannot write source, create PRs,
sign, publish packages, use deployment environments or restore contribution
artifacts/caches.

Eligible merged changes since the latest completed stable release are batched into
one candidate. The initial cursor is the reviewed source in `ci/core-release-start.json`.
Direct main commits without a merged PR stop preparation for operator reconciliation.
A `release:none`-only addition does not create a duplicate candidate. Reserved RC
numbers are never reused, even after an abandoned run. A feature or breaking change
selects the next minor target; its RC sequence starts independently. Only a completed
stable release advances the cursor.

The reviewed [release configuration](../ci/core-release.json) pins both supported
platforms, `linux/amd64` and `linux/arm64`, and the upstream base digests for the installer images. Automatic
preparation dispatches one native hosted-runner job per platform. Candidate builds
verify that the pinned upstream digests contain a native image. The
[installer image recipe](../docker/installer-images.Dockerfile) rebuilds Caddy
with the selected Go dependencies and patches the Alpine packages in both
installer images. The release manifest uses the digests of the built images.
Change the recipe and base pins through normal review. Whenever the built
PostgreSQL digest changes, rehearse the supported source-to-target upgrades on
both platforms and list the exact previous image references under
`postgres_predecessors` in the same patch. Use each installed Core image digest
when qualifying updates from Core-built images.
These pins do not independently qualify distribution or hardware support.

The dispatcher submits the exact source SHA, source configuration and CI
run/attempt to `core-release.yml`. The workflow rechecks CI and reachability
before build and after publication approval. It runs release tooling from the
reviewed workflow checkout and builds from a separate checkout of the admitted
source. The approval digest binds the CI admission receipt to the candidate.
The publisher checks anonymous registry access for the built installer images
before signing. New GHCR packages initially have private visibility. If this
check fails on the first candidate, a package administrator must make both
installer packages public and rerun the failed publication job.
The signing certificate identifies the workflow revision, and the signed
provenance identifies the candidate source revision. Its main-ref dependency
records the workflow commit. When the candidate differs, the signed release
parameters also record its exact commit in `source_sha`. Verification checks
both values against the release identity.

Candidate builds select the version when their job starts. Already-published
or `release:none` changes can skip the build. Publication shares a queue with
promotion and checks completed release sources across versions and platforms
before reserving a tag. An older source cannot publish after a newer one.
The dispatcher uses the source SHA and platform to identify existing runs.

## Authorization and enablement

`CORE_RELEASE_PREPARATION_ENABLED=true` enables automatic dispatch and public
candidate preparation. Review the merged source/configuration and exposure of
candidate artifacts before enabling it. The build is read-only and does not
publish images or sign artifacts.

Preparation produces `release-plan.json`, `release-inputs.json` and `CHANGELOG.md`
inside the candidate directory, not the repository. The input receipt records
its exact source and included PR classifications. The approval document binds
these bytes along with the image archives, compiled baseline and release record.
The installation archive contains those same metadata bytes. Its digest in the
signed record and archive provenance authenticates the notes and receipt without
another signing workflow or an additional source commit.

`CORE_RELEASE_PUBLICATION_ENABLED=true` enables automatic RC publication. The `core-release` environment must allow only `main`, have
no required reviewers or wait timer, and keep administrator bypass disabled.
Keep the immutable tag rules below active. Candidate validation enforces the
pre-v1 selection and exact source/configuration before registry or signing work.

The existing `approval.json` filename identifies the candidate's immutable
identity manifest; it does not imply a human approval step. The publisher checks
its digest, generated metadata, image/archive bytes, migration catalog and exact
main CI admission automatically. The flags can remain enabled for normal v0
development. Disable preparation/publication if qualification or provider
controls are unavailable; do not weaken checks or broaden permissions to recover.

## Immutable identities and publication

Protect `v*`, `core-candidate/**/*` and `core-published/**/*` tags against updates
and deletion, with no bypass actors. Creation remains allowed for the protected
publisher. Verify the provider rules separately; local create-only code cannot
prevent an administrator from changing rules outside this workflow.

Publication first reserves:

- `v0.X.Y-rc.N`: exact source revision shared by the candidate identity.
- `core-candidate/v0.X.Y-rc.N/linux-amd64` (or `linux-arm64`): exact approval digest,
  full artifact/migration record, source/workflow identity, candidate metadata
  hashes and hashes of the reviewed configuration, workflow and toolchain file.

The annotated tags contain JSON and point directly at the source commit. The
record binds the installation archive, every image digest and migration catalog.
The source also binds Dockerfile base/tool pins and dependency lockfiles. The
publisher reuses the existing OCI copy, image qualification, SBOM, provenance
and signing steps; contribution output is never promoted.

Review the installed inventory and dated advisory results for the exact
candidate under the [dependency update policy](../SECURITY.md#dependency-updates).
Repeat the advisory review against the same digests before promotion.

After signing, verification requires the expected public repository, workflow,
candidate source, signer revision, hosted runner and current run/attempt for all fourteen subjects:
record and archive provenance, plus provenance and SBOM for each of six images.
Historical candidates with the original official installer images retain their
original attestation set.
Only then is `core-published/v0.X.Y-rc.N/linux-amd64` created and the GitHub prerelease published. A candidate tag or an
uploaded Actions artifact alone is not a completed release.

Each platform has its own GitHub Release and unchanged asset filenames. AMD64
retains the version tag, such as `v0.1.1-rc.1`; ARM64 uses
`v0.1.1-rc.1-linux-arm64`. Stable ARM64 releases use `v0.1.1-linux-arm64`.
The manifest and signed record retain the common version without this download
tag suffix. This keeps each published asset set immutable.

Select the release matching the Docker daemon, which can differ from the host:

```sh
docker info --format '{{.OSType}}/{{.Architecture}}'
gh release download v0.1.1-linux-arm64 --repo Braidplane/braidplane-core --dir arm64-release
```

For AMD64 use `v0.1.1`. Verify the downloaded record and archive before following
the bundled installation guide. The installer rejects a mismatched manifest;
changing its platform field cannot convert images to a different architecture.

## Promote a candidate

Dispatch promotion from `main` with the candidate and platform:

```sh
gh workflow run core-release-promote.yml --repo Braidplane/braidplane-core --ref main -f candidate=v0.1.0-rc.2 -f platform=linux/amd64
```

The workflow selects the latest completed RC, checks its original successful run,
and verifies the complete signature set again. It does not rebuild. It creates the stable
version tag and GitHub Release with cumulative notes, then creates the stable
`core-published` tag after the release assets. RC publication and promotion share
a concurrency group with `queue: max`, so up to 100 pending runs wait without
replacing one another. Promotion selects the newest candidate source on main;
completion time breaks ties for the same source. The main-only `core-release` environment has no required
reviewers or wait timer, and administrator bypass is disabled.

The stable assets are identical to the candidate assets. The signed archive and
record retain the RC version; `promotion.json` binds the stable alias to the exact
RC identity. Stable release notes use the stable heading. Existing `v0.0.1`
remains available.

Downstream consumers pin source, migration and OCI digests. Retain verification
receipts, signature bundles, archive and identity JSON before Actions retention
expires. Tags retain identity, not downloadable archive bytes or run receipts.

## Interrupted and retried runs

1. Inspect the exact candidate run/attempt and retained journal. Missing
   `core-published/` means incomplete, even when registry images exist.
2. Preserve the candidate, approval digest, partial signatures and logs. Rerun a
   failed publication job in the same run while its original candidate is
   available. It validates those same bytes automatically. Digest copies can be repeated;
   verification requires the new attempt's signatures before completion.
   If a newer source completes first, retain the older run and any draft for
   audit. The older run can no longer finalize publication.
3. A new build may produce different bytes. Never replace a reserved identity,
   delete tags or weaken checks. If the candidate was lost, prepare a
   newly reviewed version from the latest successful main source; the old
   reservation remains audit history and does not consume its pending changes.
4. For a terminal preparation failure before reservation, inspect the failure
   and retry that run. The dispatcher deliberately does not restart an existing
   run just because another completion event arrives. Manual `core-release.yml`
   dispatch remains available with the source SHA, configuration and exact
   successful main CI run/attempt. An optional expected version can refuse an unexpected
   selection. Incorrect values fail admission.
5. If source advances while a candidate is building or queued, its original
   artifact identity remains unchanged; newer main CI can queue a later candidate. An older candidate cannot reuse a
   version reserved for different source or bytes.

Superseding/security releases get new identities. Prior completed releases remain
available for audit and rollback decisions; database migration compatibility still
governs whether rollback is safe.

Local checks:

```sh
python3 -m unittest scripts.test_prepare_core_release scripts.test_core_release_version scripts.test_core_release_identity scripts.test_publish_core_release scripts.test_promote_core_release
bash scripts/go-toolchain.sh test -short ./ci
```

Local checks do not prove provider branch restrictions, tag enforcement, live
publication or signer acceptance. Record those results from the actual automatic
release run; a passing build or queued job alone is insufficient. See [CI trust boundary](CI_TRUST_BOUNDARY.md).

## Verification record for v0.6.0-rc.53

On 15 December 2026 the latest complete signed pair was
[linux/amd64](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.53)
and [linux/arm64](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.53-linux-arm64).
Both download tags resolve to `48c4ccced01c285b7985e8e3f89bf4bab073e1b7`.
The [signing workflow](https://github.com/Braidplane/braidplane-core/blob/0fea3ce1a54d8f35e1c10635b15e5ba35fff1251/.github/workflows/core-release.yml)
ran at `0fea3ce1a54d8f35e1c10635b15e5ba35fff1251` in
[AMD64 attempt 1](https://github.com/Braidplane/braidplane-core/actions/runs/49621051900/attempts/1)
and [ARM64 attempt 1](https://github.com/Braidplane/braidplane-core/actions/runs/49621056155/attempts/1).
The verifier at `3303ae4b881b8c555da947870e204507eb2e680e` accepted both sets.
This snapshot says nothing about later commits, connector acceptance or promotion.

The [operator pins](rc53-verification.json) list every uploaded asset SHA-256,
OCI manifest reference, migration identity and completion tag object by platform.
The checks used GitHub asset digests, the annotated completion tags and successful
run metadata. These share GitHub's trust boundary. Review and retain the pins
independently before using them to accept a download.

| Per platform | Verified coverage |
| --- | --- |
| record.json and installation.tar.gz | Two individual provenance subjects. The record binds the archive hash, migration and six images. Neither file has its own SPDX subject. |
| backend, frontend, migrate, cli, edge, postgres | Six single-platform manifests, each with provenance and SPDX at the same digest. Buildx checked manifest bytes and configured platform. No independent layer extraction or binary hashes. |
| release.json, release-inputs.json, release-plan.json, CHANGELOG.md | Each matched its copy in the signed archive byte for byte. |
| approval.json and identity.json | Asset hashes only for standalone bytes. The completion tag message matches the parsed identity and binds the approval digest. Neither has individual provenance or SPDX. |

The archive includes installation scripts, notices and fixtures. It references
images by digest. The four Core binaries inherit image coverage. Edge and
Postgres package third-party software under Core's release identity, which
does not establish the upstream builds' provenance. GitHub's generated source
snapshots, intermediate CI archives and separately built CLI bundles have no
subjects in this set. Identify source by commit. No standalone binary was
among the eight uploaded assets on either platform.

### SPDX findings

All twelve Syft 1.55.0 predicates passed the pinned SPDX 2.3 JSON Schema
(Draft 7, structural validation). Counts below are package entries, relationships,
then literal `NOASSERTION` counts for declared and concluded licenses.
Repeated packages count separately.

| Image | AMD64 | ARM64 |
| --- | --- | --- |
| backend | 455 / 6654 / 352 / 436 | 453 / 6654 / 350 / 434 |
| frontend | 83 / 245 / 81 / 83 | 83 / 245 / 81 / 83 |
| migrate | 64 / 189 / 63 / 64 | 64 / 189 / 63 / 64 |
| cli | 67 / 198 / 66 / 67 | 67 / 198 / 66 / 67 |
| edge | 182 / 795 / 149 / 182 | 182 / 794 / 149 / 182 |
| postgres | 59 / 1071 / 6 / 59 | 59 / 1070 / 6 / 59 |

Each document describes one image and links it to packages with CONTAINS.
Both backends link pgx/v5 to the Core module through DEPENDENCY_OF.
AMD64 pgx v5.11.0 matches the source go.mod. Core module entries show
UNKNOWN versions, so use the signed source revision. AMD64 inventories include
Caddy v2.11.9 and PostgreSQL 18.7. Alpine musl 1.2.6-r3 declares MIT with no
license conclusion. The frontend inventories omit Tailwind and daisyUI from
the source development dependencies. An installed image scan cannot establish
the complete build graph, embedded asset origins or license compliance.

### SLSA Build assessment

Use the published SLSA v1.2 [requirements](https://slsa.dev/spec/v1.2/build-requirements),
[distribution guidance](https://slsa.dev/spec/v1.2/distributing-provenance),
[verification guidance](https://slsa.dev/spec/v1.2/verifying-artifacts)
and [platform assessment](https://slsa.dev/spec/v1.2/assessing-build-platforms).
The signed subjects show L1 provenance. **No formal Build level claimed.**
Platform-wide security practices remain unverified and standalone metadata
lacks individual provenance. L2 also requires a trusted generator.

| Control | Assessment for the signed subjects |
| --- | --- |
| Producer platform choice and consistency | Met for L1. Both runs use the same main workflow and native hosted Ubuntu build and publication jobs. L2 capability of this configuration remains unverified. |
| Producer distribution and provenance existence | Met. GitHub serves in-toto SLSA v1 statements by digest for all 16 build subjects. Each identifies the workflow, invocation and output. |
| Distribution recommendations | Met for per-artifact mapping, multiple predicates per image and Rekor timestamps. Separate named provenance attachments absent. Long-term retention, overwrite prevention and independent mirrors unverified. |
| Builder completeness | Met at best-effort L1. External parameters identify the main workflow. The only resolved Git dependency is the signer. Core records the dispatched source, platform and version under internal release parameters. Full external inputs and dependency closure remain unverified. |
| L2 hosting and authenticity | Hosted execution and signature integrity met. The verifier checks GitHub OIDC, hosted runner, public repository, signer revision, workflow identity and timestamp. Exclusive signing authority unverified. |
| L2 accuracy and tamper controls | Unmet for GitHub as control plane. Repository code supplies required fields including builder and build type. The tenant exception for output digests and optional dependencies cannot cover these fields. A separately governed workflow trust boundary and controls against tenant modification remain unverified. |
| Verifier identity and policy | Met for signature, SHA-256 subject, predicate type, exact builder, build type, external parameters, candidate and attempt. No configured builder-to-level policy. Assign no elevated trust from this receipt. |
| General security practices | Unverified for administrator access, transport and secret management across the platform, patch cadence and incident response. L3 isolation and unforgeability were outside this assessment. |

The builder and certificate identity is
`https://github.com/Braidplane/braidplane-core/.github/workflows/core-release.yml@refs/heads/main`.
The build job uploads candidate bytes. A separate job in the core-release
environment rechecks them and has OIDC and attestation write permissions.
The [predicate generator](https://github.com/Braidplane/braidplane-core/blob/0fea3ce1a54d8f35e1c10635b15e5ba35fff1251/scripts/core_release_provenance.py)
uses Actions context and release metadata. The pinned actions/attest step
signs that file. Trust therefore extends to workflow editors, repository
scripts, actions, runner infrastructure and environment administrators.
A signature cannot independently confirm the script's account of the build.

### Repeat the consumer check

Run from a trusted checkout with Bash, authenticated read access through
GitHub CLI (tested with 2.107.0), jq, curl, Python 3.12 and Buildx 0.37.2.
Allow reads from GitHub, GHCR, Sigstore and PyPI. If Buildx is installed
per user, link its executable into the temporary Docker configuration as
shown. Keep the output directory private. Stop on any error or unexpected
additional statement and investigate before accepting the set.

```bash
set -euo pipefail
EVIDENCE=$(mktemp -d)
export EVIDENCE
export DOCKER_CONFIG="$EVIDENCE/docker"
mkdir -p "$DOCKER_CONFIG/cli-plugins"
if [ -x "$HOME/.docker/cli-plugins/docker-buildx" ]; then
  ln -s "$HOME/.docker/cli-plugins/docker-buildx" "$DOCKER_CONFIG/cli-plugins/"
fi
docker buildx version
repo=Braidplane/braidplane-core
for arch in amd64 arm64; do
  tag=v0.6.0-rc.53
  if [ "$arch" = arm64 ]; then tag="$tag-linux-arm64"; fi
  d="$EVIDENCE/$arch"
  mkdir "$d"
  jq --arg a "$arch" '.[$a]' doc/rc53-verification.json > "$d/pins.json"
  jq .expectations "$d/pins.json" > "$d/expected.json"
  source_sha=$(gh api "repos/$repo/commits/$tag" --jq .sha)
  test "$source_sha" = "$(jq -r .source_sha "$d/expected.json")"
  object=$(gh api "repos/$repo/git/ref/tags/core-published/v0.6.0-rc.53/linux-$arch" --jq .object.sha)
  test "$object" = "$(jq -r .completion_tag_object "$d/pins.json")"
  gh api "repos/$repo/git/tags/$object" > "$d/tag.json"
  gh release download "$tag" --repo "$repo" --dir "$d/assets"
  python3.12 -I - "$d" <<'PYFILES'
import json, sys
from pathlib import Path

directory = Path(sys.argv[1])
pins = json.loads((directory / "pins.json").read_bytes())
if {p.name for p in (directory / "assets").iterdir()} != set(pins["assets"]):
    raise SystemExit("release asset list differs from the pinned inventory")
PYFILES
  jq -e --slurpfile i "$d/assets/identity.json" --slurpfile e "$d/expected.json" \
    '.object.sha == $e[0].source_sha and (.message | fromjson) == $i[0]' "$d/tag.json"
  python3.12 -m scripts.verify_core_release "$d/assets/record.json" "$d/assets/installation.tar.gz" \
    "$d/expected.json" "$d/verified" "$DOCKER_CONFIG"
done
curl -fsSL https://raw.githubusercontent.com/spdx/spdx-spec/aadf3b0b8dbbabdb4d880b0fc714255fea436ff7/schemas/spdx-schema.json -o "$EVIDENCE/schema.json"
python3.12 -m venv "$EVIDENCE/env"
"$EVIDENCE/env/bin/python" -m pip install jsonschema==4.25.1
"$EVIDENCE/env/bin/python" -I - <<'PY'
import hashlib, json, os, tarfile
from collections import Counter
from pathlib import Path
from jsonschema import Draft7Validator

root = Path(os.environ["EVIDENCE"])
schema = (root / "schema.json").read_bytes()
assert hashlib.sha256(schema).hexdigest() == "239208b7ac287b3cf5d9a9af23f9d69863971102a5e1587a27a398b43490b89b"
validator = Draft7Validator(json.loads(schema))
for arch, pins in json.loads(Path("doc/rc53-verification.json").read_bytes()).items():
    d = root / arch
    result = d / "verified"
    receipt = json.loads((result / "verification.json").read_bytes())
    assert receipt["expectations"] == pins["expectations"]
    assert receipt["release"]["images"] == pins["images"]
    assets = d / "assets"
    for name, digest in pins["assets"].items():
        assert hashlib.sha256((assets / name).read_bytes()).hexdigest() == digest
    with tarfile.open(assets / "installation.tar.gz") as archive:
        for name in ("release.json", "release-inputs.json", "release-plan.json", "CHANGELOG.md"):
            path = f"braidplane-v0.6.0-rc.53-linux-{arch}/{name}"
            assert archive.extractfile(path).read() == (assets / name).read_bytes()
    subjects = {"record": "record.json", "archive": "installation.tar.gz"}
    expected = {key: (name, pins["assets"][name]) for key, name in subjects.items()}
    for key, image in pins["images"].items():
        for kind in ("provenance", "sbom"):
            expected[key + "." + kind] = image.split("@sha256:")
    for item in receipt["verified"]:
        raw = (result / item["file"]).read_bytes()
        assert hashlib.sha256(raw).hexdigest() == item["sha256"]
        key = item["file"].removesuffix(".verified.json")
        name, digest = expected.pop(key)
        [entry] = json.loads(raw)
        statement = entry["verificationResult"]["statement"]
        assert statement["subject"] == [{"name": name, "digest": {"sha256": digest}}]
        if key.endswith(".sbom"):
            doc = statement["predicate"]
            validator.validate(doc)
            packages = doc["packages"]
            print(arch, key, len(packages), len(doc["relationships"]),
                  *(sum(p.get(field) == "NOASSERTION" for p in packages)
                    for field in ("licenseDeclared", "licenseConcluded")),
                  Counter(r["relationshipType"] for r in doc["relationships"]))
    assert not expected
PY
```

Retain both verification.json receipts and their hashed statement files.
Partial directories do not count. The extra checks above require exactly
one statement per result and compare subject names as well as digests.
The release verifier alone checks the digest and basic inventory structure.

For offline rejection checks run
`python3.12 -m unittest scripts.test_verify_core_attestation scripts.test_verify_core_release scripts.test_verify_core_oci scripts.test_core_release_sbom scripts.test_core_release_provenance`.
The 23 synthetic tests passed, including altered bytes, wrong identity or
attempt, mixed archive and record, and missing signature evidence. Mocked
responses exercise policy. The live reads above exercise cryptography.
