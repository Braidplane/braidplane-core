# Distribution license review for v0.7.0

Codex reviewed the published v0.6.0 baseline on 18 December 2026.
Both v0.7.0 candidate decisions remain open. The [artwork review](#vendor-artwork)
identifies a separate rights question for the frontend.
[Server notice delivery](https://github.com/Braidplane/braidplane-core/issues/949)
and [component eligibility](https://github.com/Braidplane/braidplane-core/issues/950)
have separate acceptance criteria. The [rc.53 assessment](../OSPS_RC53.md) still applies to that release.

## Server notice

The [PostgreSQL 18.7 COPYRIGHT](https://github.com/postgres/postgres/blob/f5c41f6681c910b3f69951bf6fb97c6d74605d25/COPYRIGHT)
has SHA-256 `3d6af92ff8a4c2cdf69afb1cf44edea727922f5cd0cf8b5f72b11cdecac8fdfd`.
The [installer packager](../../scripts/installation/package.py) checks the
[server file](../../scripts/installation/postgresql.COPYRIGHT) before writing
either archive. The [image build](../../docker/installer-images.Dockerfile)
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
The [attestation verifier](../../scripts/verify_core_attestation.py) matched
the two downloaded archive hashes to provenance and all twelve image digests
to signed SPDX subjects from runs
[50107783699](https://github.com/Braidplane/braidplane-core/actions/runs/50107783699)
and [50107789480](https://github.com/Braidplane/braidplane-core/actions/runs/50107789480),
attempt 1. Both installers retained the tagged LICENSE, NOTICE and installer recipe.
Installers have no separate SPDX predicate.

Digests are SHA-256. Entry counts include the image itself.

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

## Baseline decisions

The [OpenSSF control](https://baseline.openssf.org/versions/2026-08-28#osps-le-0202)
tests the license of released software. This review covers the identified
grants, including data and bundled code. It does not certify compliance with
every attribution, source distribution, patent or trademark condition.

| Artifact on both platforms | v0.6.0 source assessment |
| --- | --- |
| Installer | Eligible software terms. Core scripts, examples and settlement assets match the reviewed tree. |
| Backend | Eligible terms for the identified code, including the MiniCore source. The upstream build provenance limit is described below. |
| Frontend | Eligible software terms. Vendor artwork has a separate rights hold. No clearance for the whole image. |
| CLI and migrate | Eligible terms for the identified Go code, embedded data and copied runtime files. |
| Edge | Eligible terms for the resolved Caddy build, inherited packages and default web assets. |
| PostgreSQL | Eligible terms for the server, identified contributions, entrypoint, gosu and inherited packages. Server notice delivery is a separate check. |

No reviewed software grant establishes an incompatible component.
Keep OSPS-LE-02.02 unverified for the distribution while the artwork issue remains.
The following records let a reviewer compare the next candidate with both baselines.

### How to read the evidence

The [component ledger](v060-licenses.tsv) groups 1,816 non-image entries by
family, name, version and declaration. Image roots identify containers.
`*N` counts repeated entries within one image. The SPDX declaration is the
original scanner output. Source terms identify the principal grant or file
groups for this component. Read them with the exceptions below. A plus sign
between terms separates file groups. It does not express a choice of license.

* **OSI** refers to the [OSI license list](https://opensource.org/licenses).
  For an “or later” grant the listed version supplies the basis. Where a
  component offers alternatives, one qualifying route suffices.
* **FSF** refers to the [FSF list](https://www.gnu.org/licenses/license-list.en.html),
  including [original BSD](https://www.gnu.org/licenses/license-list.en.html#OriginalBSD),
  [X11](https://www.gnu.org/licenses/license-list.en.html#X11License),
  [CC0](https://www.gnu.org/licenses/license-list.en.html#CC0) and
  [public domain](https://www.gnu.org/licenses/license-list.en.html#PublicDomain).
  A dedication covers only the named material and assumes no other encumbrance.
* **definition** records a review against the [Open Source Definition](https://opensource.org/osd)
  and [four freedoms](https://www.gnu.org/philosophy/free-sw.en.html).
  These grants allow use for any purpose, source study and modification,
  redistribution and distribution of modified versions. Notice, marking,
  non-endorsement and source-sharing conditions survive. This is a reviewer
  assessment of the identified terms, without claiming individual OSI approval.
* **scope** identifies the two zero-byte Alpine virtual dependency groups.
  Their dependencies have separate entries.

For Go modules, SHA-256 covers the named file in the exact
[Go module archive](https://proxy.golang.org/). For explicit repository
references use the recorded Git revision. For Debian use the named path
inside the backend. For Alpine the record and hash identify the
[aports](https://github.com/alpinelinux/aports/tree/master) revision, path
and APKBUILD bytes. The two virtual groups have no license file.

The [nested module records](v060-module-files.tsv) identify 56 additional
license files by module, version and hash. These supplement the module roots.
The [Debian reference table](v060-debian-references.tsv) maps all 96 distinct
custom identifiers to the affected records. The [asset inventory](v060-assets.tsv)
records file and embedded payload hashes. A shared row means the observed
bytes matched on both architectures. Paths inside binaries identify the
source of the matched bytes. Binary names distinguish programs within an image.

### Go and Caddy

The two xeipuuv modules use LICENSE-APACHE-2.0.txt. Both Go versions
([1.24.6](https://github.com/golang/go/blob/go1.24.6/LICENSE) and
[1.26.12](https://github.com/golang/go/blob/go1.26.12/LICENSE)) share the same
BSD-3-Clause text. The UNKNOWN Core rows identify the [first-party module](../../LICENSE).
Core module versions matched the tagged THIRD_PARTY_NOTICES.txt.
Only the AMD64 backend lists cpuid/v2 v2.2.11. Both Edge images use v2.4.0.

Both final caddy.buildinfo records matched all 147 resolved versions and Go
module sums. The UNKNOWN caddy main package comes from the
[xcaddy v0.4.7 template](https://github.com/caddyserver/xcaddy/blob/e0e8f68a0f4bef11bfd04c4fb3091052ad36132f/environment.go#L415).
It imports Go timezone data and the standard Caddy modules. Caddy v2.11.9
and both replacements had byte-identical license files in the two images
and upstream modules. x/net v0.64.0 replaces v0.63.0 under BSD-3-Clause.
compress v1.20.3 replaces v1.20.1. The default Caddyfile and welcome page
matched [caddyserver/dist](https://github.com/caddyserver/dist/tree/33ae08ff08d168572df2956ed14fbc4949880d94)
under Apache-2.0.

| Mixed source | Decision |
| --- | --- |
| compress v1.20.2 in Core and v1.20.3 in Edge | BSD-3-Clause includes Snappy-derived files. gzhttp uses Apache-2.0. MIT covers the xxhash implementation and selected helpers. Both final Caddy binaries contain references to internal/snapref and zstd/internal/xxhash. |
| [MCP SDK v1.9.0](https://github.com/modelcontextprotocol/go-sdk/blob/v1.9.0/LICENSE) | Keep MIT for contributions without relicensing consent and Apache-2.0 for converted and new code. CC BY 4.0 covers non-spec documentation. The example server image is outside the Core build. |
| sigs.k8s.io/yaml v1.6.0 | MIT wrapper, Go BSD files and MIT/Apache YAML material. The v2 port retains LICENSE.libyaml. The v3 ports also distinguish libyaml from the remaining Apache implementation. |
| CEL, OpenTelemetry, Arrow and OPA | Retain Go BSD grants alongside Apache. Arrow also includes MIT and LLVM exceptions. OPA's Wasm sources include BSD RE2 and libmpdec, MIT glob and printf code, permissive Sun math code and LLVM libc++ files. |
| Chroma, pgerrcode and go-metrics | Liberation Mono has OFL-1.1 terms separate from Chroma's MIT code. The pgerrcode MIT code carries PostgreSQL data terms. The go-metrics two-clause grant adds a disclaimer about the authors' views. |

The nested list includes source-only tools and tests for comparison.
The Windows Wintun binary and quic-go project logo are outside the selected
Linux payloads. Their separate licenses do not apply to the Go packages by
association. The ten distributed MPL source ZIPs matched [MPL_SOURCES.sha256](../../MPL_SOURCES.sha256)
in all eight Core images, as did the five root notice and source records
listed above. The River shared archive also includes an MIT Levenshtein implementation.

### Debian backend

All 119 package paths resolved on both platforms. libgcc-s1 and libstdc++6
link to gcc-12-base. Their record explicitly includes both libraries in the
[GCC runtime exception](https://www.gnu.org/licenses/gcc-exception-3.1.html).
The 19 NOASSERTION rows have package records. For example, the glibc
utilities use GPL-2.0-or-later while the main library uses LGPL-2.1-or-later.
The archive keys carry no copyright claim in the keyring record. The support
files use GPL-2.0-or-later.

Read the package-specific file selections before applying a scanner label.
The [e2fsprogs notice](https://github.com/tytso/e2fsprogs/blob/25ad8a431331b4d1d444a70b6079456cc612ac40/NOTICE)
separates LGPL-2.0 ext2fs from MIT-style lib/et and lib/ss.
The SIPB headers allow use, changes and redistribution with a publicity
restriction. MIT Kerberos starts with a two-clause grant and retains
contributor conditions. The bzip2 and PCRE2 variants allow changes with
origin or notice conditions. PCRE2 relaxes downstream binary notice propagation.
The Beerware request in libbsd and libmd is optional. Retention of the notice
is required. The libgcrypt record includes separate OCB patent terms.

Git's GPL-2.0 record also covers BSD reftable, LGPL xdiff, EDL histogram,
MIT sha1dc and zlib code. For OpenSSH, preserve origin and name conditions
on modified versions. The [OpenSSH patch](../../docker/openssh-client-rekey.patch)
changes sshconnect2.c. The [libtasn1 patch](../../docker/libtasn1-cve-2025-13151.patch)
changes the LGPL library. Expat retains MIT. Both backend images include
source artifacts for all three under `/usr/share/licenses/braidplane/sources/runtime/`.

The no-derivatives labels on GNU license documents preserve the license
texts themselves. The Perl Hsieh paragraphs have no matching file selection
in that record. Debian's liblzma5 explicitly dedicates the library to the
public domain. The tentative declaration for Windows and packaging notes
cannot override it. The Cyrus SASL advertising conditions require credit.
The [FSF original BSD assessment](https://www.gnu.org/licenses/license-list.en.html#OriginalBSD)
distinguishes free status from GPL compatibility. A package list alone
cannot establish that two programs form a combined derivative work.

### Alpine and PostgreSQL

The 60 non-virtual package versions and declarations matched their
Alpine recipes. A recipe can cover several outputs. The ledger preserves
the scanner field and uses library-specific terms where the source
distinguishes them. For Alpine packaging files, keys, release identifiers
and krb5-conf the basis is the distribution's own package record.
I checked the SHA-512 sums for 38 upstream archives against the recipes,
including the separately reviewed mailcap, XZ and tzdata inputs.
The [Alpine archive mirror](https://distfiles.alpinelinux.org/distfiles/v3.24/)
uses the filenames in the recipes.

The AMD64 BusyBox APK matched
the pinned recipe checksum and aports commit 6422f83c. The ARM64 build
creates a local packaging commit (a49f76c2) from the same
[BusyBox recipe](https://github.com/alpinelinux/aports/tree/6422f83c4def36e87e1f3dab6033284a72f85dae/main/busybox).
Only the ARM64 images carry that rebuild's source tarball and recipe tree.
Record source delivery separately from GPL-2.0 eligibility.

* Both Edge copies of /etc/mailcap and /etc/mime.types matched the
  [source archive](https://distfiles.alpinelinux.org/distfiles/v3.24/mailcap-2.1.54.tar.xz)
  verified against the recipe SHA-512. The split Public and Domain references
  describe one Red Hat dedication. Bellcore terms cover the separate manual
  page in mailcap-doc, absent from the inventories.
* The [XZ 5.8.5 source](https://github.com/tukaani-project/xz/blob/v5.8.5/COPYING)
  matched the recipe SHA-512. liblzma uses 0BSD. The extra AND token is a
  conjunction. The scripts and build system have other terms. The
  [2026f timezone archive](https://data.iana.org/time-zones/releases/tzdata2026f.tar.gz)
  also matched its recipe hash. Its dedication excludes three BSD source
  files, distinct from the installed zone data.
* The GCC 15.2.0 recipe selects libgcc_s.so and libstdc++.so for the
  PostgreSQL images. The [libgcc](https://github.com/gcc-mirror/gcc/blob/releases/gcc-15.2.0/libgcc/libgcc2.c)
  and [libstdc++](https://github.com/gcc-mirror/gcc/blob/releases/gcc-15.2.0/libstdc%2B%2B-v3/src/c%2B%2B11/string-inst.cc)
  sources specify GPL-3.0-or-later with the GCC Runtime Library Exception 3.1.
* [ICU 78.1](https://github.com/unicode-org/icu/blob/release-78.1/LICENSE)
  uses Unicode-3.0. Preserve the older ICU notice, BSD dictionary terms,
  data acknowledgements, timezone dedication and MIT JSON terms where
  applicable. The generic ICU field misses this split.
* [LZ4 1.10.0](https://github.com/lz4/lz4/blob/v1.10.0/LICENSE) assigns
  BSD-2-Clause to lib and GPL terms to the utilities. The PostgreSQL
  images contain the library. Likewise keyutils.c in keyutils 1.6.3
  specifies LGPL-2.0-or-later. The [e2fsprogs 1.47.4 notice](https://github.com/tytso/e2fsprogs/blob/v1.47.4/NOTICE)
  separates lib/et (libcom_err) under MIT-style SIPB terms.
* The krb5 1.22.4 NOTICE starts with BSD-2-Clause and retains contributor
  notices. MIT in the recipe alone does not identify those terms.
  libpsl includes Chromium's BSD lookup code. musl retains BSD regex
  and architecture-specific notices. libxslt and libexslt each have
  a permissive MIT-style grant in the upstream Copyright file.
  Alpine's certdata.txt identifies MPL-2.0 separately from the packaging tools.
* OLDAP-2.8 is OSI listed. Cyrus SASL adds attribution and advertising
  conditions. The [LLVM exception](https://github.com/llvm/llvm-project/blob/llvmorg-21.1.8/llvm/LICENSE.TXT)
  adds permissions to Apache-2.0. Preserve that exception with LLVM code.
* All 60 PostgreSQL extension control files on each platform matched the
  [18.7 tree](https://github.com/postgres/postgres/tree/f5c41f6681c910b3f69951bf6fb97c6d74605d25).
  Keep file-specific grants alongside the server license. These include the
  Spencer regex notice, BSD and public-domain pgcrypto material, MIT and BSD
  utility code, Ryu's Apache option and LLVM exceptions. Control-file matches
  establish extension identity without certifying a reproducible binary build.
* Both entrypoint scripts matched [Docker Library PostgreSQL](https://github.com/docker-library/postgres/tree/8f2ee71bed4f994e6ebd17593767b1caf1b87d77/18/alpine3.24)
  under MIT. docker-enforce-initdb.sh links to docker-ensure-initdb.sh.
  Both gosu binaries matched the corresponding [1.20 release hashes](https://github.com/tianon/gosu/releases/tag/1.20).
  The upstream tag omits the v prefix. Its [Apache grant](https://github.com/tianon/gosu/blob/29b939aa5bd4dc588af765b8248f6e39150d2565/LICENSE)
  and two module dependencies agree with this source identification.

### Embedded module data

I compared exact input bytes with the final binaries after applying image
layer replacements. A match establishes byte presence. Identical inputs can
share one match. This check cannot identify every transformed or compressed
input, or prove that a code path runs.

* Both backend programs contain the [MIT password list derivative](../../pkg/passwordpolicy/DATA_SOURCE.txt)
  from zxcvbn 4.4.2. The server contains the Core API schema.
  The server and frontend contain the [Apache ODCS 3.2.0 schema](../../pkg/odcs/schema/README.md).
* All five Core application binaries contain 19 matched meta-schema files
  from jsonschema/v6 v6.0.3. Keep the Apache package grant and
  [JSON Schema's BSD and Academic Free License texts](https://github.com/json-schema-org/json-schema-spec/blob/aa9b2d32fc1a346fd20a2bb642408b9cc384dc81/LICENSE)
  distinct. Protobuf edition defaults match the BSD module in those binaries and Caddy.
* The server also includes River migration SQL (MPL-2.0), gqlparser's
  imported GraphQL prelude (BSD) and OPA capability data, schemas, call
  graph and Wasm runtime (Apache-2.0 plus the file terms above).
* Caddy contains the Apache browse template, Smallstep's AWS certificate
  data and the Go fallback DER bundle. Certificate bytes serve as public
  trust data. Package grants cover the surrounding code. They convey no
  authority to issue certificates or represent the named parties.
* The CA bundle and zoneinfo files in CLI, frontend and migrate matched
  the backend copies on each platform. The scratch images also carry the
  same Debian copyright records. Preserve Mozilla MPL terms on the CA
  source data and GPL terms on the Debian tools. The Alpine images have
  a different bundle, covered by their own APK records.

### MiniCore

The signed inventories list gosnowflake v2.2.0. Both the server and admin
binary on each platform contain the matching glibc and musl shared libraries
from the [Apache-licensed Go driver](https://github.com/snowflakedb/gosnowflake/tree/b989aed64e4a360eaa79a8ded5f2cac8f56e7b63).
The asset table records all four hashes. These are embedded even if the
process never loads the library.

The [driver import](https://github.com/snowflakedb/gosnowflake/commit/b477061cbde86a5ab4a7a5a0d850dca05d66be16)
points to the Rust project. The [contemporaneous source](https://github.com/snowflakedb/drivers/tree/3264ee931d11cca13e2ed7f4e45d7ab93b55291a/sf_mini_core)
and the [Apache-2.0 license commit](https://github.com/snowflakedb/drivers/tree/be3d88808f61713626f4295781f8bc29613a044c/sf_mini_core)
share Git tree `4096dc073abd44567ad699079dbcd912e60dff1f`.
All four files contain sf_core_full_version and the 0.0.1 version string.
The manifest has no direct runtime crates. cbindgen is a build dependency.

[Rust](https://www.rust-lang.org/policies/licenses) uses MIT and Apache
terms. The ARM64 glibc file contains paths identifying addr2line 0.25.0,
gimli 0.32.0, miniz_oxide 0.8.9 and rustc-demangle 0.1.25. Their published
Cargo manifests all offer MIT or Apache-2.0. miniz_oxide also offers Zlib.
These paths are evidence for that file only. The driver hashes identify
the delivered objects. No upstream build attestation tying the four files
to a specific Rust toolchain or exhaustive crate list was established.
Do not infer that stronger provenance from a new Core tag.

### Installer and frontend

Each installation archive had 43 payload files plus SHA256SUMS. Both
checksum sets matched. The Python, SQL, examples, demo and settlement
assets matched Core inputs under Apache-2.0. The remaining records contain
release metadata, the build recipe and empty package markers.

The 116 frontend asset and icon files matched across platforms.
115 matched the tagged source directly. Rebuilding the styles stage with
the locked dependencies reproduced app.css on ARM64, SHA-256
`851b163115c7001da5335bb591ad9cc39bc9216ce206caefb11931b114659a33`.
Tailwind 4.3.3 and daisyUI 5.7.47 use MIT. The separate vendored daisyUI
5.5.19 CSS and htmx 2.0.11 JavaScript matched their npm package files and
licenses (MIT and 0BSD respectively).

All 23 generic SVGs matched lucide-static 1.23.0 after removing comments,
local titles and whitespace. Keep the ISC notice and the Feather MIT
attributions for database and terminal. The 21 [app exports](../../brand/icons/app/README.md)
have Apache-2.0 permission with trademark rights reserved.

### Vendor artwork

All nine connector artwork hashes matched the [vendor records](../../brand/icons/data-sources/vendors/metadata.json).
The [existing decision](../../brand/icons/data-sources/RELEASE_REVIEW.md)
authorizes provisional retention of seven marks. A trademark use policy
does not by itself grant everyone permission to modify and redistribute
artwork. Simple Icons' CC0 dedication cannot settle those underlying rights.

| Files | Source decision for both frontend digests |
| --- | --- |
| Git | Keep Jason Long's [CC BY 3.0](../../brand/icons/data-sources/licenses/git-CC-BY-3.0.txt) attribution. It permits sharing and adaptation. Observe the [mark policy](https://git-scm.com/about/trademark). |
| MongoDB and Google Drive | Official files. [MongoDB standards](https://www.mongodb.com/legal/trademark-usage-guidelines) and [Drive guidance](https://developers.google.com/workspace/drive/api/guides/branding) describe identification uses. Drive allows integration identification without preapproval subject to its conditions. Neither establishes unrestricted downstream artwork rights. |
| GitHub and MySQL | [GitHub](https://brand.github.com/foundations/logo) restricts artwork and modification. [MySQL's conditions](https://www.mysql.com/about/legal/trademark.html) describe particular badges. Neither resolves this distributed file's rights. |
| HubSpot and PostgreSQL | [HubSpot developer terms](https://legal.hubspot.com/hs-developer-terms) depend on the solution and supplied asset. The [PostgreSQL policy](https://www.postgresql.org/about/policies/trademarks/) specifies permitted treatments. A database server license cannot settle logo rights. |
| BigQuery and Snowflake | [Cloud icons](https://cloud.google.com/icons) and [Snowflake branding](https://www.snowflake.com/brand-guidelines/) do not establish a general downstream modification grant for these files. |

The eight entries marked Vendor artwork remain unverified for free
redistribution and modification. This is a source rights decision today.
A candidate digest cannot resolve it. Before claiming full coverage, document
an applicable grant or replace those badges with generic icons or text.
Remove unused files from the shipped tree too. Hiding them in the UI leaves
the bytes in the image. No vendor permission or removal is assumed here.

## Candidate acceptance pending

For each v0.7.0 platform record the tag, source SHA, installer digest and six
image digests. Verify provenance and SPDX subjects against those exact bytes.
Compare versions, replacements, source hashes and embedded assets with these
tables. Reassess additions and changes, including build flags and local patches.
Compare the final recipient paths above with the upstream notice for the
actual server version. Record the reviewer, date and separate results for
each artifact under [#949](https://github.com/Braidplane/braidplane-core/issues/949)
and [#950](https://github.com/Braidplane/braidplane-core/issues/950).
Apply the [release rights checklist](../RELEASE_RIGHTS.md) to the final payloads.
