# Upgrade from v0.5.0 to v0.6.0

Community Core is in **Public Beta**. As the self-hosted operator, you own
availability, backups and recovery. Plan downtime. Keep v0.5.0 running if you
cannot restore its database and keys or verify the upgrade on an isolated copy.

This guide covers the single-host Compose bundle. It follows the
[RC 44 release notes](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.44)
and the migration catalog through version 74. Check your exact candidate for
later changes. A prerelease is for rehearsal. Check the
[latest promoted release](https://github.com/Braidplane/braidplane-core/releases/latest)
before switching traffic.

The promoted v0.5.0 bundles still identify their original build as
`v0.5.0-rc.10`. Match the revision and digests against the promotion record.
Both [AMD64 RC 44](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.44)
and [ARM64 RC 44](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.44-linux-arm64)
list the corresponding v0.5.0 PostgreSQL image as an allowed predecessor.
The installer replaces the database container on its existing volume after
backup. Recheck that allowance for your target build.

## Check for breaking changes

| If you use | Before the upgrade |
|---|---|
| SQL transforms | Quoted aliases now keep their case in contracts, row keys, JSON and CSV. If you expect `matchdate`, change `` AS `MatchDate` `` to `AS matchdate`. Check downstream references and remove duplicate names. |
| Legacy wishlist storage | Migration 25 drops the empty table and stops if any registrations remain. Check the table below before you start. |
| Delegated provider grant renewal | Users must renew consent and machines must register again for the expanded refresh operation. Reconnect older HubSpot grants without a saved issuer in the browser before delegated renewal. |
| CLI automation | In JSON and YAML from `braidplane data-source capabilities`, replace `connectors[].support_level` with `connectors[].maturity.level`. Allow a missing level for operator-installed adapters. |
| FTPS file creation | With `overwrite: false`, a generic unavailable reply now stops the upload. Verify that the server explicitly reports missing files and the account can inspect the target. |
| Buffered FTPS overwrites | Core stages the file before replacing the target. Test temporary file creation, deletion and rename over an existing file. [Inspect both paths after failure](connectors/ftp.md#check-a-failed-overwrite). |
| HTTP pipeline sources | Non-2xx responses now stop delivery and checkpoint advancement. Recovery also refuses these retained responses. Use a direct saved query to inspect an error body. |
| S3, Git or FTPS sinks | Conflicting `overwrite` values now fail. Set the value once or match the operation and `sink.config`. Check the intended replacement policy before you run. |

Use a database account with read access to the v0.5.0 Core database.

```sql
SELECT version, dirty FROM public.core_schema_migrations;
SELECT count(*) FROM public.wishlist_registrations;
```

Expect version 18, `dirty = false` and zero registrations. Stop on any other
result. If registrations remain, back them up and resolve their retention with
the data owner. Never clear the table just to pass the check. A refusal at
migration 25 can leave earlier migrations applied and the ledger dirty.

## Rehearse and back up

1. Use Linux Docker with Compose, Python 3.11+ and OpenSSL. Verify the signed
   release record, image digests, `release.json` and `installation.tar.gz` for
   the same tag and architecture. ARM64 tags end in `-linux-arm64`. Keep the old
   bundle and images. After signature verification, extract the archive and run
   `sha256sum --check SHA256SUMS`. Read the bundled `INSTALL.md` and `RECOVERY.md`.
2. Confirm the release owner has qualified this transition. The upgrade keeps
   the installed topology and configuration. Keep the same platform. For a PostgreSQL
   image change, stop unless the new bundle lists the old digest in
   `postgres-previous-images` for a package update. A Debian to Alpine move
   needs a separate logical restore into fresh storage and collation checks.
3. Rehearse the full procedure on an isolated copy with external delivery
   blocked. Check space for both image sets, the backup and a restored database.
   Record expected rows, keys, checkpoints and run IDs for comparison.
4. For each cutover, block traffic, webhooks, schedules, notifications and
   external writers. Drain jobs and record uncertain writes. Keep provider
   access blocked even when the installer restarts workers.
5. From the installed release's tools directory, run the following commands.
   Replace the example paths. Use a fresh protected directory outside the
   installation for each backup. The backup stops application services.

```sh
python3 -m scripts.installation.lifecycle backup /protected/braidplane \
  --backup-directory /protected/backups/preflight
python3 -m scripts.installation.backup /protected/backups/preflight
python3 -m scripts.installation.restore_probe /protected/backups/preflight
```

Protect the dump, receipt, configuration, role credentials, original encryption
keys and TLS material. Verify a separate off-host copy with the same backup
checker. The probe discards its restored database. Verify key access and
expected data in your isolated rehearsal before continuing.

## Apply and verify

From the extracted target bundle, run the upgrade with a second fresh backup
path. The installer takes a stopped-write backup, runs forward migrations,
applies grants and starts services before recording the new release.

```sh
python3 -m scripts.installation.lifecycle upgrade /protected/braidplane \
  --release "$PWD/release.json" \
  --backup-directory /protected/backups/cutover
python3 -m scripts.installation.lifecycle status /protected/braidplane
```

Verify the cutover backup with the same backup checker and protect a copy off-site.
Check the installed identity against the manifest and confirm readiness at
`/readyz`. Repeat only the ledger query. Expect the target catalog version
and `dirty = false`. Sign in, verify access to an encrypted connection and
test a synthetic pipeline with the [matching CLI and API](api/alpha.md).
Compare destination records and checkpoints. Reconcile outstanding writes
before reopening traffic and schedules.

## Recover after failure

Keep ingress and workers stopped. Check actual container status. Preserve
`.upgrade-in-progress.json`, logs, both manifests and the backups. Do not
delete the journal, clear a dirty ledger or start old images on a newer schema.

Use a reviewed forward fix or restore the pre-upgrade backup and matching keys
into fresh isolated storage with the original bundle's recovery procedure.
The restore holds application startup. Verify grants, decryption and data before
planning service resumption. Restoring loses later database changes. It cannot
undo a provider write, Git commit or sent notification. Compare each destination
with the recorded run before retrying or enabling workers.
