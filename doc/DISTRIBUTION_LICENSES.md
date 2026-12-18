# Distribution license review for v0.7.0

Codex reviewed the published v0.6.0 baseline on 18 December 2026.
Maintainer review and both v0.7.0 candidate decisions remain open.
[Server notice delivery](https://github.com/Braidplane/braidplane-core/issues/949)
and [component eligibility](https://github.com/Braidplane/braidplane-core/issues/950)
have separate acceptance criteria. The [rc.53 assessment](OSPS_RC53.md) still applies to that release.

## Server notice

The [PostgreSQL 18.7 COPYRIGHT](https://github.com/postgres/postgres/blob/f5c41f6681c910b3f69951bf6fb97c6d74605d25/COPYRIGHT)
has SHA-256 `3d6af92ff8a4c2cdf69afb1cf44edea727922f5cd0cf8b5f72b11cdecac8fdfd`.
The [installer packager](../scripts/installation/package.py) checks the
[server file](../scripts/installation/postgresql.COPYRIGHT) before writing
either archive. The [image build](../docker/installer-images.Dockerfile)
checks both the server executable's version and the copied bytes.
Update both checks against upstream when changing the server.
Neither the psql client nor the pgerrcode data notice supplies this file.

Expected paths on Linux AMD64 and ARM64 follow. Image paths start at
`/usr/share/licenses/braidplane/`. Installer paths start at the extracted bundle root.

| Recipient | Files to compare on the next candidate |
| --- | --- |
| Installer | LICENSE, NOTICE and scripts/installation/postgresql.COPYRIGHT against source and SHA256SUMS |
| Backend, frontend, CLI and migrate | LICENSE, NOTICE, THIRD_PARTY_NOTICES.txt, SOURCE_AVAILABILITY.txt, MPL_SOURCES.sha256 and sources/ against the release inputs |
| Edge | caddy.LICENSE, golang-x-net.LICENSE, klauspost-compress.LICENSE and caddy.buildinfo against the resolved modules |
| PostgreSQL | postgresql.COPYRIGHT against the upstream commit for the shipped server |

## Published baseline

[AMD64](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0)
and [ARM64](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-linux-arm64)
retain v0.6.0-rc.75 from
[fc03bd7c](https://github.com/Braidplane/braidplane-core/tree/fc03bd7c1620d973d0f7302caafb0105915ee5d5).
The [attestation verifier](../scripts/verify_core_attestation.py) matched
the two downloaded archive hashes to provenance and all twelve image digests
to signed SPDX subjects from runs
[50107783699](https://github.com/Braidplane/braidplane-core/actions/runs/50107783699)
and [50107789480](https://github.com/Braidplane/braidplane-core/actions/runs/50107789480),
attempt 1. Both installers retained the tagged LICENSE, NOTICE and installer recipe.
Installers have no separate SPDX predicate.

Every artifact below remains **unverified** for OSPS-LE-02.02. The last column
counts SPDX entries including the image itself. Digests are SHA-256.

| Platform | Artifact | Digest | Entries |
| --- | --- | --- | ---: |
| linux/amd64 | backend | `747ad1ffa1147ff9ed25d783016b44cfa80add9faa007d8ffc5de77b040f3bc0` | 460 |
| linux/amd64 | cli | `3042dfd117e4d68c81bfac23be25e216b71057be34754a9e19b74bd9cbe4c9bc` | 67 |
| linux/amd64 | edge | `1ce6af28c63843c503e22dbc0edb44c8ffe3d3ba78ef7bad5bacc0686f35b95f` | 182 |
| linux/amd64 | frontend | `38b14678097cd03e0e682e8cef255026b1674899bef34b5df056b1b2f2ae7f77` | 83 |
| linux/amd64 | installation.tar.gz | `5dc1621a46bc0c078ea61eb11bfe8ca440730418981d8d13a4a8adfb3abfdd1e` | — |
| linux/amd64 | migrate | `5f7458b29c3d4b1173e4a6e602f83e3024d70a903d8b89cb3d673358a559b70a` | 64 |
| linux/amd64 | postgres | `54425d521767602561724555eff6e2bc342655510b0fbdaf9c1d368205c0837a` | 59 |
| linux/arm64 | backend | `f394208601a9dec8e574e71f0081e8b7ff121d0815145ec979c0223cab5c7d64` | 458 |
| linux/arm64 | cli | `d0451f263600fe249a4ca861ad8f93205e8ad3f65e66a1bce8e0f95e239de466` | 67 |
| linux/arm64 | edge | `70ceeb8f6921094b92241c85c5b2e980bb228adc122858329d000cab21539710` | 182 |
| linux/arm64 | frontend | `77a081bc8a88402a4db43576a292c9ca5d632fb7e24610d8f1e49705c5fc710c` | 83 |
| linux/arm64 | installation.tar.gz | `33c1ce61737e36cc6d6fd9a86a772a4784fc44ca3e90a95505fec31819b63841` | — |
| linux/arm64 | migrate | `9e87cc6ad396839fc233dc144633dfbfe2d393bdc2c74fcdb77042527a2b44d0` | 64 |
| linux/arm64 | postgres | `fdfefcc1e949706c8d197847058b1af30ddffb299a5806541cb0e7d0646c7723` | 59 |

## Component evidence

The [baseline ledger](v060-licenses.tsv) groups the 1,816 non-image entries by
family, name, version and declaration. Each image appears separately with
`*N` for repeated entries. The image roots above identify containers only.
The screen column records possible license matches. An open row needs review
and carries no presumption of incompatibility.

* **Go modules.** For each version from the [Go module proxy](https://proxy.golang.org/),
  the record identifies a root license file and its SHA-256 when available.
  Of 314 versioned dependencies fetched, 312 had a root LICENSE, LICENSE.md,
  LICENSE.txt or COPYING. For 262, a matching portion of an
  [SPDX template](https://github.com/spdx/license-list-data/tree/v3.27.0/text)
  suggests an [OSI-approved license](https://opensource.org/licenses).
  The screen compared lowercase ASCII letters and digits, normalized HTTPS to
  HTTP and ignored introductory attribution. It compared Apache terms through
  the end of the conditions and allowed trailing text. Check extra grants,
  exceptions, nested files and actual linked code before relying on any match.
  The two xeipuuv modules lack those root filenames. The gosu v1.20.0 proxy
  lookup failed. Check its upstream tag and build identity separately.
* **Core images.** All versioned third-party Go module names and versions
  matched headings in the tagged THIRD_PARTY_NOTICES.txt. Backend alone has
  cpuid/v2 v2.2.11 on AMD64. Edge uses v2.4.0 on both platforms.
  The UNKNOWN Core rows refer to the first-party module under
  [Apache-2.0](../LICENSE). Check generated code, Go runtime files,
  embedded assets and shipped source ZIPs separately.
* **Debian backend.** The ledger hashes 117 matching copyright records from
  digest-checked layers on both platforms. Two GCC library paths lacked a
  matching regular file. Follow their links before classifying them.
  In apt 2.6.2 the Expat paragraph grants MIT permissions and retains
  the notice condition. [OSI MIT](https://opensource.org/license/mit)
  covers this grant. Other apt files include GPL terms. Review mixed notices,
  Git, OpenSSH and local patches file by file.
* **Edge.** The UNKNOWN caddy row represents the build wrapper.
  Both caddy.buildinfo files matched all 147 effective dependency versions
  and Go module sums. The three delivered license files matched the upstream
  module roots. Caddy v2.11.9 uses [Apache-2.0](https://opensource.org/license/apache-2-0).
  x/net v0.64.0 replaces v0.63.0 under [BSD-3-Clause](https://opensource.org/license/bsd-3-clause).
  compress v1.20.3 replaces v1.20.1. Its BSD terms have separate file groups
  including Apache terms for gzhttp. Check the linked subset.
* **Alpine images.** The record gives the installed APK database license field
  for each version, checked per architecture. PostgreSQL's zero-size
  .postgresql-rundeps entries are virtual dependency groups. Review the
  packages they pull in. For xz-libs 5.8.5-r0 the scanner's extra AND reference
  is a conjunction in the package declaration. Check the public-domain parts
  of xz and tzdata 2026f-r0 against their source. Review BusyBox 1.37.0-r34
  separately for vendor AMD64 packages and the ARM64 rebuild.
* **Edge mailcap 2.1.54-r0.** Both installed databases give one Public Domain
  declaration where SPDX splits Public and Domain. The
  [archive](https://distfiles.alpinelinux.org/distfiles/v3.24/mailcap-2.1.54.tar.xz)
  matched the [recipe SHA-512](https://github.com/alpinelinux/aports/blob/6422f83c4def36e87e1f3dab6033284a72f85dae/main/mailcap/APKBUILD).
  Both images' /etc/mailcap and /etc/mime.types matched those source files.
  COPYING records Red Hat's dedication, consistent with the
  [FSF public-domain entry](https://www.gnu.org/licenses/license-list.en.html#PublicDomain).
  The separate Bellcore terms for mailcap.5 apply to the manual in the doc
  subpackage, absent from both package inventories.
* **PostgreSQL.** Both inventories report 18.7. The upstream grant matches
  the [OSI PostgreSQL License](https://opensource.org/license/postgresql).
  This conclusion covers the server grant alone. Check bundled extensions,
  gosu, its Go runtime and inherited libraries.
* **Outside the module lists.** Check installer scripts, examples and settlement
  assets, CA bundles and zoneinfo copied into scratch images. Compare the
  [ODCS 3.2.0 schema](../pkg/odcs/schema/README.md) (Apache-2.0),
  [password list](../pkg/passwordpolicy/LICENSE) (MIT), vendored htmx 2.0.11
  (0BSD) and daisyUI 5.5.19 (MIT) with actual payloads. Distinguish the
  locked CSS inputs Tailwind 4.3.3 and daisyUI 5.7.47 from vendored files.
  [Artwork and trademark review](../brand/icons/data-sources/RELEASE_REVIEW.md)
  remains separate. Generator inventory alone cannot establish inclusion.

## Candidate acceptance pending

For each v0.7.0 platform record the tag, source SHA, installer and six image
digests, verified subjects, reviewer and date. Repeat the ledger comparison
and inspect final filesystems, including overrides and removals. Check each
recipient path above and compare the server bytes with the matching upstream
COPYRIGHT. Record notice results separately from eligibility. Resolve open
terms against the [release rights checklist](RELEASE_RIGHTS.md). For any
confirmed ineligible material identify affected digests and required removal
or replacement before accepting a new candidate.
