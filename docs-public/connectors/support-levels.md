# Connector maturity and evidence

Community Core is in Public Beta. Each connector's maturity applies to its advertised
workflows. Check the operations, credential modes and limits for the workflow
you plan to run. No connector is currently classified as Supported.

## Levels and qualifiers

| Maturity | What you can expect | Evidence required to enter the level |
|---|---|---|
| Beta | A bounded workflow is usable. A primary workflow may have a material gap, require custom logic or lack end-to-end verification. | Document what works, where it stops, any workaround and the intended Preview scope. Cover the shipped path and its main failure modes with deterministic tests. |
| Preview | The primary advertised workflow works end to end using the documented setup. Remaining gaps affect secondary cases or narrower configurations. | Close material gaps in the primary workflow. On a named tagged candidate, run it against an authorized provider or protocol-compatible environment with the advertised credential mode. Verify the destination result and ordinary failure and retry behavior. Publish the exact scope, evidence and remaining limits. |
| Supported | Every advertised workflow and configuration delivers the documented result on a current release and can be operated through normal failures and recovery. | Qualify the advertised operations and credential modes on a current tagged release. Use destination evidence to verify applicable pagination and limits, credential recovery, interruption and resume, and replay safety. Record the scope and have a maintainer review the evidence before promotion. |

A gap is material if it can cause missing or duplicate data, unexpected external
effects, an unrecoverable run or custom logic for a primary workflow. When
workflows have different limits, display the limiting maturity for the workflow
the user is configuring. A read-only connector can reach Supported for its
advertised reads.

These qualifiers describe scope:

| Qualifier | Meaning |
|---|---|
| Source-only | Reads are implemented; sink writes are unavailable. A read-only connection can also restrict a sink-capable connector. |
| Sink-capable | Specific writes are implemented. Load mode, permissions and replay policy still constrain each operation. |
| Provider-limited | Provider scopes, quotas, API behavior, app approval or deployment setup restrict the documented scope. |
| Unsupported | The operation/auth/payload/mode is unavailable. Selectors and validation must not offer it as executable. |
| Unverified | Implementation or historical evidence exists, but the specified provider/environment/version combination has no qualifying verification record. |
| Planned | No shipped native connector. Reads and writes are unsupported today; generic HTTP access is a separate customer-authored integration. |

Provider test and live modes identify the account environment. Either mode can
be used by a workflow at any maturity if the connector offers it.

See the [connector streaming matrix](index.md) and [streaming guide](streaming.md)
for native-file and SQL-result streaming modes, limits and platform restrictions.

## Shipped scope

Hover over the question mark next to the maturity badge to see what the
connector can do and how we've tested it. You can also focus or tap the icon.
In Builder, open a source or sink to see its limits.
Check provider access separately for each saved connection.
Run `braidplane data-source capabilities --output text` for the installed CLI
build, which can differ from the server. Structured output includes
`connectors[].maturity` and `connectors[].capabilities`. The latter lists
operations, load modes, payload binding, pagination, throttling and credential
recovery. Unlisted operations and payloads are unsupported.
The maturity metadata lists available credential methods separately from the
qualification record, which identifies the scope of any provider tests.

The connector descriptor API also includes `maturity` metadata.
Operator-installed adapters have no Core qualification. The evidence record
shows the gaps still open for existing Preview scopes.

| Connector | Level | Reads and payloads | Writes / load modes | Incremental and pagination | Auth/setup and recovery limits |
|---|---|---|---|---|---|
| [PostgreSQL](postgresql.md) | Preview | Parameterized SQL → rows | Authored SQL insert/update/upsert; rows | Watermark; no automatic result-page traversal | Static database credentials; customer rotates and grants least privilege. Private hosted access requires an operator-pinned endpoint. |
| [MySQL](mysql.md) | Preview | Parameterized SQL → rows | Authored database-native SQL; rows | Watermark; no automatic result-page traversal | Static database credentials; customer rotates and grants least privilege. |
| [BigQuery](bigquery.md) | Preview, provider-limited | Query jobs → rows | `insert_rows` append, not merge/upsert or bulk load | Watermark; bounded internal query-result pagination | Service account or managed Google OAuth; IAM and billing required. Testing-mode OAuth expires after seven days; reconnect is required. |
| [Snowflake](snowflake.md) | Preview, provider-limited | Parameterized SQL → rows | Authored `INSERT` or [keyed MERGE](snowflake.md#merge-rows-by-a-text-key) for full text rows. No `COPY INTO` | Watermark; no public result pagination | Password where policy permits, or saved-connection customer WIF. WIF needs operator infrastructure and customer-admin grants; unsaved draft WIF tests are unavailable. |
| [MongoDB](mongodb.md) | Preview, Beta for keyed upserts and collection changes | Find/aggregate → JSON document array; count metadata | Explicit insert, update and delete. Core v0.6.0-rc.37 for Linux ARM64 accepts rows or JSON arrays for [keyed upserts](mongodb.md#upsert-by-key) in ordinary pipelines. | Watermark or [collection changes](mongodb.md#read-changes-from-one-collection) on a replica set | Static database credentials; customer owns roles and rotation. |
| [HTTP](http.md) | Preview, provider-limited. Beta for [POST search pagination](http.md#page-through-a-post-search) | Explicit requests; JSON/CSV/file/form payloads | Explicit request body; JSON/CSV/file/multipart; provider defines append/upsert semantics | GET cursor, page number or next link. POST search cursor in a JSON body. Cursor or timestamp watermark. | Static headers/API key/bearer/basic, or customer OAuth app. Customer owns endpoint, scopes, API version and operation semantics; reconnect after revocation. |
| [Stripe](stripe.md) | Preview, source-only | Customers, subscriptions, invoices and PaymentIntents → rows | Unsupported | One page by default. Fixed invoice windows follow the cursor up to a page cap on Core v0.6.0-rc.3 ARM64. Inline event windows include explicit draft deletions. A seeded event watermark resumes with overlap. | Stripe Apps OAuth or a restricted account key, scoped to test or live mode. Both methods still need verification against a Stripe account. |
| [HubSpot](hubspot.md) | Preview, provider-limited | List/search contacts, companies, deals and discovered custom objects → rows. Beta archive scans show currently archived companies. | Unique-key upsert with explicit field mapping. Beta inline sinks link a contact to a company or archive one company. | Cursor; list/search pagination and bounded throttling | OAuth or private app token. More scopes require reconnect, not token refresh. Custom-object entitlement is account-specific. API `2026-03`. |
| [FTP](ftp.md) | Preview, provider-limited | CSV/JSON/XLSX → rows; raw file | File writes; CSV/JSON/XLSX serialization or raw file; no multipart | Full read only; no incremental checkpoint | Username/password over explicit FTPS with verified control/data TLS. Plaintext requires an explicit local development policy. No implicit FTPS or SFTP. |
| [Git](git.md) | Preview | Repository CSV/JSON/XLSX → rows; raw file | Explicit repository file writes/commits | Beta [branch cursor](git.md#skip-a-read-when-the-branch-is-unchanged) for CSV or JSON. No issues/PR extraction | Manual HTTPS/SSH credentials; customer rotates credentials and maintains host trust. HTTPS redirects are rejected. |
| [GitHub](github.md) | Preview, provider-limited | Shared Git repository-file runtime | Repository file writes where installation permissions allow | Beta [branch cursor](git.md#skip-a-read-when-the-branch-is-unchanged) for CSV or JSON. No native issues/PR extraction | Organization GitHub App installation and selected repository; access removal requires explicit repair/reconnect. |
| [GitLab](gitlab.md) | Preview, provider-limited | Shared Git repository-file runtime | Repository file writes where grant permissions allow | Beta [branch cursor](git.md#skip-a-read-when-the-branch-is-unchanged) for CSV or JSON. Beta [project reports](gitlab.md#read-project-reports) use bounded pages without checkpoints. | Organization OAuth connection and verified project; grant expiry/revocation requires recovery. Manual project-token repositories use Generic Git. |
| [S3](s3.md) | Preview, provider-limited | CSV/JSON/XLSX → rows; raw object/file | Object put/overwrite, not record merge; no multipart form sink | Full object or [version cursor for one prefix](s3.md#read-changes-under-a-versioned-prefix) | Static access keys, optional session token. Customer rotates keys/session credentials; automatic AssumeRole renewal is unavailable. |
| [Google Workspace](google-workspace.md) | Preview, provider-limited | Selected-file Sheets ranges → rows; Drive JSON/CSV/file; native Docs/Slides structured reads/PDF | Exact-range RAW Sheets update; Drive create/update; blank native document creation and text replacement | Optional Drive version check for inline row reads. Drive discovery uses pages. No CDC. | Managed selected-file `drive.file` OAuth and Picker. Folder selection does not grant existing children. Testing-mode grants expire after seven days. Docs and Slides passed synthetic checks on stable Core. Live selected-file verification is pending. |

The Beta [HubSpot company search](hubspot.md#read-company-changes) returns
active companies modified in a fixed window or since a committed cutoff with overlap. Check archives separately.
Search can miss changes that HubSpot has yet to index.

No listed connector implements general CDC. A watermark/cursor must be applied
by the authored operation; it is not a complete synchronization guarantee.
Deletes, late updates, ordering and schema drift require an explicit workflow
contract. A lookback can reread late updates; it does not deduplicate writes.
SQL upserts and MongoDB writes require operation-specific replay evidence.

For file-backed XLSX, sources select one worksheet/range; sinks create workbook
output. Formula evaluation, preservation of existing workbook artifacts,
OpenDocument editing and multi-sheet merge are unsupported.

Connection tests prove the configured probe only. Schema refresh imports bounded
metadata into a cache; opening a detail page does not call the provider.
Missing metadata never grants write permission. Each linked guide defines exact
operation fields and payload constraints.

### Runtime and delivery limits

Default shared limits are 30 seconds, 1,000 normalized rows, 10 MB result size
and four active operations per organization/data source. Effective deployment,
query and provider limits can be lower. HTTP request/response caps and
connector-specific limits apply independently; exceeding a limit is a failure,
not successful truncation. Cancellation after a write can leave an external
effect even when Braidplane reports failure.

The catalog declares permitted replay mechanisms, not proof that every operation
is idempotent. A saved sink must choose a permitted strategy and supply the
required evidence. `unsafe` permits no replay guarantee; a ledger skips known
confirmed deliveries but does not prove an uncertain delivery absent. Verify
remote state before repeating ambiguous writes. Provider rate-limit retries
must remain within the execution deadline; they never imply unlimited retry.

## Evidence record

### What the v0.6.0 candidates verified

The [tagged connector checks](https://github.com/Braidplane/braidplane-core/issues/556)
record the provider, credentials and limits of each run. These Linux ARM64 checks
used synthetic data over TLS. Each result applies to the named candidate.

| Candidate | What the operator verified |
|---|---|
| [RC 41](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7720132923) | PostgreSQL password and MinIO static-key recovery avoided repeat writes. MongoDB password tests covered keyed upserts and unsafe retries. HTTP API-key POST searches kept the checkpoint on failure. Keyed upserts and POST search pagination remain Beta. |
| [RC 42](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7722609307) | Generic Git with a pinned SSH host key distinguished rejected pushes from lost replies. Recovery sent no second push. GitHub App and GitLab OAuth need separate tests. |
| [RC 43](https://github.com/Braidplane/braidplane-core/issues/763#issuecomment-7725972594) | A HubSpot private app token fixture returned inconsistent contact IDs. Core held the watermark and recovery sent no second upsert. |
| [RC 44](https://github.com/Braidplane/braidplane-core/issues/765#issuecomment-7728935205) | A Snowflake password fixture returned malformed append results or lost replies. Core blocked replay in all six uncertain cases. |

MinIO tests do not establish AWS behavior. Live HubSpot and Snowflake checks
remain open. Check the records below for BigQuery, Google Workspace and other
provider or credential limits before relying on a Preview workflow.

### When a write fails

Check the destination before you repeat a write. In one supplier pricing run,
PostgreSQL committed both prices and the S3 store saved the export. Core
reported a failed run because it never received the upload confirmation.
Starting a new run could have repeated both writes.

The following checks used synthetic data on 14 December 2026 UTC with
[signed Core v0.6.0-rc.32 for Linux ARM64](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.32-linux-arm64).
They cover the operations and credentials shown here.

| What happened | What recovery did |
|---|---|
| A connection to PostgreSQL 18.7 or MySQL 26.7.0 failed before Core sent the statement. Both used password authentication. | Once the connection worked, Core wrote the two saved rows. A lost MySQL commit reply blocked another write. |
| A constraint rejected a catalog update. | Core refused to repeat it. The target rows stayed unchanged, but a PostgreSQL sequence advanced in one test. A separate MySQL test left two audit rows in a nontransactional table. |
| MinIO accepted an overwrite and lost the reply. | Core skipped the confirmed PostgreSQL update. For a naturally idempotent overwrite, it verified a matching object without another PUT. A newer, different object stopped recovery. An unsafe overwrite also stopped recovery. |
| MongoDB 8.2.12 lost an update reply, or Open Mercato v0.10.1 lost an HTTP PUT reply. | Core warned that the write was unconfirmed. The counter changed once and the order received one update. Recovery repeated neither write. |
| A simulated Snowflake append, Google Docs creation or Slides text replacement lost its reply. | Core asked the operator to check the destination. Recovery sent no second write. |

The MinIO tests used static keys on `RELEASE.2025-04-22T22-12-26Z`. MongoDB and
the Snowflake fixture used passwords. Open Mercato used separate read and write
API keys. The Workspace fixture used selected-file OAuth. Live AWS, Snowflake
and Google Workspace checks remain open.

See the [eight individual checks](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7696388656),
[pricing run and object versions](https://github.com/Braidplane/braidplane-core/issues/712#issuecomment-7696495471)
and [constraint and worker interruption tests](https://github.com/Braidplane/braidplane-core/issues/712#issuecomment-7697030380).
After worker loss, this release could label an unsafe export as safe even
though recovery refused it. [Check the sink strategy before recovery](https://github.com/Braidplane/braidplane-core/issues/729).

### What to check before you start a new run

On 14 December 2026, the following failures left different results at the
destination. The checks used signed Linux ARM64 builds, synthetic data and
TLS. PostgreSQL and MongoDB used passwords. MinIO used static keys.

| If you see this failure | Check the destination |
|---|---|
| [Core RC 36 could not save a PostgreSQL checkpoint](https://github.com/Braidplane/braidplane-core/issues/738#issuecomment-7710793654) | PostgreSQL 18.7 had already committed changes 10 and 11. The checkpoint still read 9. Compare row versions before reading those changes again. The test query skipped versions already present. |
| [An S3 upload failed on part two](https://github.com/Braidplane/braidplane-core/issues/739#issuecomment-7710794424) | MinIO still served the old object. When cleanup failed, an 8 MiB part also remained. Check incomplete uploads for the same key. |
| [Core lost the S3 completion reply](https://github.com/Braidplane/braidplane-core/issues/712#issuecomment-7710894082) | MinIO had saved all 9 MiB. Recovery confirmed a matching, naturally idempotent overwrite with one read. It stopped for an unsafe write or a later replacement. |
| [A MongoDB batch failed on RC 37](https://github.com/Braidplane/braidplane-core/issues/547#issuecomment-7712235875) | MongoDB 8.2.12 saved only the first document when a unique index rejected the second. It saved both when the reply was lost. A fresh batch can overwrite a later edit. Keep competing writes paused while you check each key and until the new batch finishes. |

Both S3 checks used Core v0.6.0-rc.36 and MinIO
`RELEASE.2025-04-22T22-12-26Z`. The [MongoDB upsert](mongodb.md#upsert-by-key)
check used Core v0.6.0-rc.37 with PostgreSQL rows and MongoDB document arrays.

### Other release and provider checks

The table lists recorded checks and their scope. A provider version appears
where the evidence identifies it. The v0.5.0 checks use published ARM64 images
and disposable fixtures. The evidence links give the date and scope of each check.
[Core v0.5.0 ARM64 release](https://github.com/Braidplane/braidplane-core/releases/tag/v0.5.0-linux-arm64)

| Scope | Available evidence | Last provider verification: date / environment / exact version |
|---|---|---|
| PostgreSQL | Password-authenticated reads, keyed upsert, password rotation and incremental writes over verified TLS | Core v0.5.0, PostgreSQL 18.7. Repeating the upsert kept one row per key. After a lost commit reply, independent reads found both committed rows. Retained recovery refused to repeat the write, although the run summary reported replay as safe. In Core v0.6.0-rc.3 ARM64, a pipeline using authored SQL applied a newer update and a deletion marker and ignored stale versions. After another lost commit reply, the committed checkpoint stayed at 6 and retained recovery refused to repeat the write. A separate batch that violated a check constraint left the destination and checkpoint unchanged. The 9 December 2026 UTC retest used signed Core v0.6.0-rc.9 AMD64. One ordinary write, one write with `RETURNING` output capped at one row, and one incremental run all warned after a lost commit reply. Retained recovery refused to repeat the writes. Independent reads showed the same rows and transaction IDs, and the incremental checkpoint stayed at 6. Recovery after a confirmed rollback and upstream change capture remain open. [Reads and rotation](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519030372), [Keyed upsert](https://github.com/Braidplane/braidplane-core/issues/546#issuecomment-7518803380), [Lost commit reply](https://github.com/Braidplane/braidplane-core/issues/546#issuecomment-7522641330), [Tagged checkpoint checks](https://github.com/Braidplane/braidplane-core/issues/546#issuecomment-7528925634), [Signed lost-reply retest](https://github.com/Braidplane/braidplane-core/issues/623#issuecomment-7535902373) |
| MySQL | Password-authenticated reads and keyed writes over verified TLS | Core v0.5.0, MySQL 26.7.0. Replacing the password restored the saved read. A check constraint rolled back a two-row InnoDB batch. Retained recovery after a confirmed rollback remains open. On the signed Core v0.6.0-rc.8 AMD64 candidate, MySQL committed both rows before the fixture dropped the reply. Core warned the operator to check the destination. Retained recovery refused to repeat the write, and independent reads found the same rows. [Password recovery and batch refusal](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7523241526), [Write check](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519186857), [Signed lost-reply retest](https://github.com/Braidplane/braidplane-core/issues/621#issuecomment-7534759042) |
| MongoDB | Password-authenticated find, insert, update, delete and watermark extraction over verified TLS | Core v0.5.0, MongoDB 8.2.12. Database readback confirmed each write. Replacing the password restored the connection test and the saved find. On Core v0.6.0-rc.2 AMD64, two saved finds used compound sorting and returned two documents each. On signed Core v0.6.0-rc.7 ARM64, a saved MongoDB aggregation used `updated_at` as the watermark and wrote the first batch to PostgreSQL 18.7. A destination constraint rejected the next batch, leaving the rows and watermark unchanged. After the fixture constraint was removed, a fresh extraction used the prior watermark, delivered the batch, and advanced the watermark. Change streams remain open. This release did not include keyed upserts. [Write evidence](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519186857), [Password recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7523315984), [Tagged sort and limit](https://github.com/Braidplane/braidplane-core/issues/589#issuecomment-7526430392), [Signed watermark check](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7534770778) |
| BigQuery | Service account and Google OAuth against synthetic endpoints | Core v0.6.0-rc.6 ARM64 verified schema discovery, a paged query, row-limit refusal and append with a static service account. On 9 December 2026 UTC, signed Core v0.5.0 ARM64 tested OAuth with synthetic Google and BigQuery v2 endpoints. An expired token refreshed, and new consent restored the same paged query after refresh was refused. One saved append matched independent readback. A read-only connection refused another append before dispatch. Live Google OAuth, IAM, billing and provider recovery remain pending. [Service-account fixture](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7533551863), [OAuth fixture](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7545335269) |
| HTTP | Authenticated reads, cursor and page-number pagination, JSON next links, throttling and keyed delivery with one recorded effect on a synthetic HTTPS endpoint | Core v0.5.0. Replacing an API key, Basic password, bearer token or named secret header restored its saved read. Core also renewed an expired OAuth client-credentials token. Manual authorization-code setup, consent and token refresh worked. New consent restored the saved read after refresh refusal. The GET probe received 405 on a HEAD-only path and made no fallback request. Raw workbook delivery preserved the bytes. With an API key, page numbers and relative JSON next links returned both pages in order. Invalid or timed-out drains returned no partial records. A link to another origin caused no request there. Setup failed with a two-second client-credentials token. URL discovery (#109) and each customer's endpoint still need checks. [Client credentials](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519420496), [Authorization code](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7520920083), [Keyed delivery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519030372), [Health probe and workbook delivery](https://github.com/Braidplane/braidplane-core/issues/37#issuecomment-7523741745), [Page-number and next-link checks](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7532536209), [Static credential replacement](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7533095970) |
| Stripe | Synthetic list, pagination, failure and redaction fixtures | On 17 December 2026 UTC, a [Linux ARM64 test build from v0.6.0-rc.70](https://github.com/Braidplane/braidplane-core/issues/543#issuecomment-7803615606) used the `stripe_bruno` fixture and a synthetic restricted key. PostgreSQL 18.7 received a backfill, a new invoice, a late payment and a draft deletion. A failed write blocked checkpoint advancement. The retry committed and overlapping events left all four rows unchanged. An earlier check read a fixed invoice window across two synthetic pages. Applying the batch twice to PostgreSQL kept one row per invoice. The read failed without partial rows when the fixture throttled page two. Tagged test-account and live provider verification remain pending. [Invoice window check](https://github.com/Braidplane/braidplane-core/issues/542#issuecomment-7522876421), [Test-account acceptance](https://github.com/Braidplane/braidplane-core/issues/245) |
| HubSpot | Private app token and managed OAuth. Contact reads and keyed writes over verified TLS to a synthetic CRM endpoint. | Signed Core v0.6.0-rc.7 ARM64 with the HubSpot `2026-03` protocol fixture. The fixture returned two list pages and supported contact search by custom key. Replacing the token restored the connection tests and the same saved search. Repeated upserts kept the same CRM IDs. When the fixture dropped a reply, independent reads confirmed both updates. Core reported two unresolved inputs, and retained recovery refused to repeat the write. The original hint asked the operator to check the connection. On signed Core `v0.6.0-rc.15-linux-arm64`, Core told the operator to check the affected records. The fixture recorded no second upsert. On 9 December 2026 UTC, signed Core v0.5.0 ARM64 read both contact pages using managed OAuth. The fixture refused token refresh. A repeated saved read made no provider request. Reconnecting restored that read. Independent readback confirmed one keyed contact update. Live consent, provider scopes and customer endpoints still need verification. [Tagged contact checks](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7535073664), [Signed warning retest](https://github.com/Braidplane/braidplane-core/issues/652#issuecomment-7541902191), [Signed OAuth check](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7545913401) |
| FTP | Password-authenticated CSV, JSON, XLSX and raw-copy runs over explicit FTPS | Core v0.5.0, pyftpdlib 2.1.0. A failed buffered write left partial bytes. An interrupted staged upload preserved the destination and cleared staging. A repeat with `overwrite: false` preserved the bytes and returned `QUERY_TIMEOUT`. On the published Core v0.6.0-rc.1 AMD64 candidate, both `SIZE` and the fallback `RETR` identified existing files. Core also refused to write after an ambiguous reply. When the server committed a rename and dropped the reply, Core told the operator to check the destination before retrying. The file matched the source, and retained recovery refused to upload it again. RC 1 still showed `safe`. [RC 70 on Linux ARM64](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7803543355) showed `blocked` in both summaries for all four failed copies. Password replacement restored the saved connection. [Buffered checks](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7518523986), [Formats and raw copies](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7518798867), [Staged interruption](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7519380852), [Lost reply](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7520305700), [v0.5.0 recovery](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7520352952), [v0.6.0-rc.1 retest](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7524969210) |
| Generic Git | Repository file reads and commit delivery. Saved reads and writes recovered after replacing SSH keys or an HTTPS token. | Core v0.5.0, Soft Serve v0.12.3 for SSH and local smart-HTTPS fixtures. Anonymous HTTPS reads matched the repository file. On Core v0.6.0-rc.4 ARM64, a buffered JSON write and a raw-file pipeline warned of an unconfirmed push after Core lost the reply. Both writes used authenticated smart HTTPS. Independent Git reads found one commit and the expected file per write. Retained recovery refused to repeat the raw push. Drops before acceptance and an explicit rejection left the branch unchanged. The 9 December 2026 UTC checks used signed Core v0.6.0-rc.8 ARM64 and OpenSSH 10.3p1. A scoped SSH read and a separate push matched independent repository reads. Core refused the wrong host key, and the provider refused a push with the read key. An unencrypted replacement restored verification for the writer. An encrypted replacement for the reader returned `VALIDATION_FAILED`. On signed Core `v0.6.0-rc.15-linux-arm64`, encrypted replacement keys restored the saved read and push. Connection tests refused missing or incorrect passphrases. Stable qualification remains open. [SSH delivery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519030372), [SSH recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519707965), [HTTPS credential recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519420496), [Anonymous reads and interrupted pushes](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7522299447), [Raw-file delivery and recovery](https://github.com/Braidplane/braidplane-core/issues/596#issuecomment-7523398128), [Tagged Git write checks](https://github.com/Braidplane/braidplane-core/issues/596#issuecomment-7530103736), [Signed SSH checks](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7536014105), [Signed encrypted key replacement](https://github.com/Braidplane/braidplane-core/issues/655#issuecomment-7541902755) |
| GitHub and GitLab | Local and fake-provider repository, payload and safety tests | Exact-release writes and grant recovery remain unverified for a selected repository or project. |
| S3 | HTTPS reads with static keys or a supplied session token. JSON overwrites with static or temporary credentials and raw multipart writes had independent destination readback. Schema discovery imported 1,005 objects with a 1,200-item limit. | Core v0.5.0, MinIO `RELEASE.2025-04-22T22-12-26Z`. Replacing an expired session restored the saved read. Interrupting the second upload part preserved the prior object. The multipart retest used static keys on Core v0.6.0-rc.2 AMD64. Core warned the operator to check the destination after a lost completion reply. The replacement matched the source and retained recovery refused to write again. On Core v0.6.0-rc.3 ARM64, the original run and retained recovery marked replay blocked. On 9 December 2026 UTC, Core v0.5.0 ARM64 created and replaced a MinIO object with buffered writes set to `overwrite: true`. Core refused buffered `overwrite: false` on that endpoint. Buffered conditional create requires the default AWS endpoint. After a MinIO session expired, a saved overwrite failed and preserved the original bytes. Replacing the access key, secret key and token restored the same write. On 9 December 2026 UTC, signed Core v0.6.0-rc.18 AMD64 and ARM64 refused a raw write whose overwrite settings conflicted. MinIO kept the original bytes. A control with matching create-only settings wrote the expected object. The overwrite fix still needs stable release verification. AWS operations and AWS-issued sessions remain pending. [Session writes](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7539659471), [Buffered write scope](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7538655830), [Listing](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7519707965), [Session recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7520280898), [Interrupted JSON overwrite](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7521931400), [Interrupted multipart upload](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7522041422), [Tagged completion warning](https://github.com/Braidplane/braidplane-core/issues/594#issuecomment-7526486605), [Replay summary retest](https://github.com/Braidplane/braidplane-core/issues/598#issuecomment-7528654254), [AMD64 overwrite check](https://github.com/Braidplane/braidplane-core/issues/669#issuecomment-7545050173), [ARM64 overwrite check](https://github.com/Braidplane/braidplane-core/issues/669#issuecomment-7546030912) |
| Google Workspace Sheets | Saved Sheets reads and exact-range RAW updates with synthetic selected-file consent | On 9 December 2026 UTC, signed Core v0.6.0-rc.23 AMD64 used the numeric sheet ID after another tab took the selected tab’s title. The read returned the selected cells. The update changed that tab alone. The fixture used Sheets v4. After the same title change on signed Core v0.5.0 ARM64, both operations reported success on the wrong tab. Keep worksheet titles fixed during saved reads and writes on v0.5.0. Stable verification of the fix and live Google verification remain pending. Earlier synthetic checks covered scheduling, read-only access and grant recovery. The exact build and test date for those checks remain unverified. [Stable failure](https://github.com/Braidplane/braidplane-core/issues/686#issuecomment-7543689374), [Signed Sheets retest](https://github.com/Braidplane/braidplane-core/issues/686#issuecomment-7551616158) |
| Google Workspace Drive | Saved JSON update and pipeline update with synthetic selected-file consent | On 9 December 2026 UTC, the Drive v3 fixture applied each update and dropped its reply. Signed Core v0.6.0-rc.24 ARM64 and AMD64 warned operators to check the destination. Retained recovery sent no second update. Direct reads matched the expected bytes, and the other file with the same name kept its contents. Stable and live Google verification remains pending. [Signed ARM64 release](https://github.com/Braidplane/braidplane-core/releases/tag/v0.6.0-rc.24-linux-arm64), [Drive retests](https://github.com/Braidplane/braidplane-core/issues/690#issuecomment-7553459831) |
| Google Workspace Docs/Slides | Selected-file structured reads, blank creation, exact text replacement and PDF delivery | On 9 December 2026 UTC, signed Core v0.5.0 ARM64 passed against synthetic Docs v1, Slides v1 and Drive v3 endpoints. Both saved export pipelines delivered byte-for-byte matching PDFs to a local explicit FTPS sink. Denied access exposed no file content. After simulated revocation, Core refused a saved Docs update. The fixture recorded no further mutation. Live selected-file verification remains pending. Earlier staging acceptance covered the same native operations on 17 October 2026 UTC. [Signed synthetic checks](https://github.com/Braidplane/braidplane-core/issues/247#issuecomment-7544122265) |
| Snowflake | Tagged password fixture, deterministic SQL and onboarding tests, and historical live workload-identity acceptance | On 9 December 2026 UTC, signed Core v0.5.0 ARM64 read a saved parameterized query against a synthetic endpoint. The fixture rejected a retired password before an INSERT. Replacing it restored the same read and append. Independent readback found one appended row. The fixture used TLS with OCSP disabled for its local certificate. The Core reference records earlier workload-identity checks for renewal, revocation and signing-key retirement. The exact build, provider version and date are unverified. Live password and workload-identity qualification on the current release remains pending. [Password fixture](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7545402213), [Historical workload-identity scope](https://github.com/Braidplane/braidplane-core/blob/main/doc/data-sources/SNOWFLAKE.md#known-limitations) |

On 9 December 2026 UTC, Core `v0.5.0-linux-arm64` refused saved upserts to
PostgreSQL 18.7 and MySQL 26.7.0 after the fixtures retired the passwords
and closed existing sessions. Independent reads found the original rows.
Updating each saved password restored the same upsert. Repeating it left
one updated row in each database. [SQL write password recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7540891744)

On Core v0.5.0 ARM64, PostgreSQL 18.7 and MySQL 26.7.0 exports delivered 1,201
ordered rows to explicit FTPS. Separate checks confirmed a consistent snapshot
during concurrent source changes. The destination received no file when a saved
row limit or deadline stopped a query. [SQL export checks](https://github.com/Braidplane/braidplane-core/issues/249#issuecomment-7525568914)

On 9 December 2026 UTC, signed Core `v0.6.0-rc.14` AMD64 warned after a
MongoDB 8.2.12 update hit a unique-index conflict. One document changed.
Retained recovery refused to repeat the update. Independent reads found the
same documents after recovery. A separate inline update changed only the
selected document, and Core marked the write confirmed.
[Partial update](https://github.com/Braidplane/braidplane-core/issues/645#issuecomment-7541024367),
[Inline update](https://github.com/Braidplane/braidplane-core/issues/646#issuecomment-7541024954)

On the same signed candidate, a static service-account connection to a
synthetic BigQuery endpoint imported the schema and returned two rows across
pages. A one-row limit stopped the query without partial results. A saved append
matched independent readback. On a separate append, the fixture accepted the
write and dropped its reply. Core told the operator to compare the destination
with the input. Retained recovery refused a second append.
[BigQuery read and write checks](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7541120765),
[BigQuery append check](https://github.com/Braidplane/braidplane-core/issues/639#issuecomment-7541066476)

On Core v0.6.0-rc.6 ARM64, an authored HTTP PATCH sink used an API key on a
synthetic HTTPS endpoint. Recovery confirmed an unconfirmed update once readback
matched the expected record. A stale readback left recovery blocked. Both recovery
attempts only read the destination.
[HTTP PATCH recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7532768373)

On signed Core v0.6.0-rc.7 ARM64, an authored PUT sink used an API key on a
synthetic HTTPS endpoint. A 202 response left the numeric watermark uncommitted. A
stale readback kept recovery blocked. Matching readback completed recovery and
committed the watermark without another PUT. The next run found no rows and
made no provider request. Stable release and customer endpoint checks remain
pending. [HTTP PUT and watermark recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7534915597)

On 9 December 2026 UTC, signed Core v0.6.0-rc.12 ARM64 stopped an authored HTTP
pipeline at the source when a synthetic HTTPS endpoint returned `403 Forbidden`.
The destination received no write. A 200 response delivered the expected payload.
In a paged run, the next successful request resumed from the cursor committed
before the 403. A direct saved query still returned the 403 status and body for
inspection. [HTTP source refusal and cursor check](https://github.com/Braidplane/braidplane-core/issues/635#issuecomment-7539516146)

On 9 December 2026 UTC, signed Core `v0.5.0-linux-arm64` read three order
pages from local Open Mercato v0.10.1 over HTTPS with a scoped API key.
A saved update used a separate write key and changed one existing order.
An independent provider read confirmed the update and the unchanged neighboring
order. In a later test, a relay dropped the reply after the provider applied a
write. Core reported “The data source endpoint could not be reached.” Retained
recovery refused to send a second PUT. Check the affected order before retrying.
[Open Mercato order checks](https://github.com/Braidplane/braidplane-core/issues/38#issuecomment-7551392506)

The v0.6.0-rc.6 AMD64 FTPS candidate preserved the prior file when a buffered
overwrite ran out of time, leaving a temporary upload. An explicit rename
refusal preserved the prior file and cleared staging. On the ARM64 candidate,
a lost rename reply left the complete replacement in place. The run marked
replay blocked, and retained recovery refused another upload. On 9 December 2026
UTC, signed Core v0.6.0-rc.12 AMD64 returned a warning after the fixture renamed
the file and dropped the reply. Core told the operator to compare the destination
with the source before retrying. An independent read of the server's file
matched the complete replacement. Stable release qualification remains open in
[#246](https://github.com/Braidplane/braidplane-core/issues/246).
[Buffered FTPS checks](https://github.com/Braidplane/braidplane-core/issues/612#issuecomment-7532269010),
[FTPS retained recovery](https://github.com/Braidplane/braidplane-core/issues/612#issuecomment-7532766945),
[Signed warning check](https://github.com/Braidplane/braidplane-core/issues/612#issuecomment-7539062756)

On 14 December 2026, [signed Core v0.6.0-rc.35-linux-arm64](https://github.com/Braidplane/braidplane-core/issues/246#issuecomment-7704457889)
copied a 256 KiB file with separate reader and writer passwords on pyftpdlib
2.1.0. Explicit FTPS rejected an untrusted certificate. On both explicit FTPS
and local development FTP, an interrupted upload left the old file intact.
When the server refused both rename and cleanup, a complete temporary copy
remained beside the old file. A lost reply after a successful rename left the
new file in place. Core blocked replay in all eight failed runs. Recovery
sent no further writes. An external FTPS server remains unverified.

On 9 December 2026 UTC, a saved Generic Git JSON overwrite on Core
`v0.5.0-linux-arm64` failed after a Git 2.54.0 fixture retired its HTTPS token.
Independent reads found the same branch tip and file. Replacing the token
restored the saved write. The repository then held the expected file and one
new commit. [HTTPS write recovery](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7540507360)

### Git push recovery

On 15 December 2026 UTC, two pipelines wrote to disposable Git 2.54.0
repositories over SSH. One wrote a raw file and the other wrote a JSON
array. Both used a saved private key and a pinned host key.

| What the repository did | What a separate read showed |
|---|---|
| A pre-receive hook declined the push. | The branch stayed at the same commit. |
| Git accepted the push but the reply never reached Core. | Each push added one commit. All 32,768 bytes of the raw file matched the input. The JSON file contained the expected row. |

On [signed Core v0.6.0-rc.41-linux-arm64](https://github.com/Braidplane/braidplane-core/issues/556#issuecomment-7720132923),
the hint suggested checking credentials even when the error named the hook.
[Signed Core v0.6.0-rc.42-linux-arm64](https://github.com/Braidplane/braidplane-core/issues/760#issuecomment-7722609307)
pointed to the branch rules and hook output instead. Both builds warned
about lost replies. Recovery sent no second push in any of the eight runs.
See [how to check a failed push](git.md#check-a-failed-push).

### Reading the evidence

Use the recorded operation, authentication mode and version when comparing test
results. Metadata-only Proof checks metadata; test extraction, delivery and
recovery through the corresponding operations.

A promotion record must include the exact Braidplane commit/release, provider
API/protocol version (or an explicit non-versioned service), UTC test date,
environment, objects/operations, auth/renewal/revocation scope, pagination and
throttling, full/incremental/CDC behavior, deletes/late updates/schema changes,
load/replay/recovery behavior, evidence links, remaining limits and maintainer review.
An absent field means **unverified**, not an implied pass. Store detailed
evidence in the owning issue or authorized artifact; keep secrets and customer
payloads out of public records.

## Maintenance ownership

| Responsibility | Maintained native connector | Customer-authored HTTP operation |
|---|---|---|
| Credential storage and safe runtime injection | Braidplane | Braidplane |
| Managed token refresh and failure diagnostics | Braidplane for implemented OAuth/WIF modes; provider controls expiry/revocation | Braidplane for supported OAuth grants; customer registers and maintains the provider app |
| Consent, resource grants, static rotation and reconnect | Customer administrator; provider enforces grants; deployment operator owns configured provider app | Customer administrator and provider |
| Provider API-version changes | Braidplane updates its native client and fixtures; provider owns API policy | Customer updates paths, request shapes, version headers and response interpretation |
| Pagination and throttling | Braidplane within the documented connector policy; provider owns quotas | Customer selects correct extraction/pagination policy; Braidplane enforces implemented bounds and retries |
| Schema drift | Braidplane refreshes/maps supported metadata and reports failures; customer reviews affected operations/contracts | Customer maintains schema/operation mapping; Braidplane validates supported shapes |
| Business mappings, keys and duplicate semantics | Customer authors and approves; Braidplane enforces declared contracts/replay policy | Customer authors and qualifies provider semantics; Braidplane enforces declared policy |
| Ambiguous writes and recovery | Customer verifies remote effects and authorizes replay; Braidplane supplies retained evidence and supported recovery | Same; a generic request cannot infer provider rollback or deduplication |
| Deployment, egress and monitoring | Deployment operator; hosted Braidplane operators own hosted infrastructure | Same |

## Planned portfolio

These connectors are planned and are not available yet. The table lists the
proposed first operations for each system.

| Candidate | Intended first scope |
|---|---|
| SQL Server | Source and sink |
| SFTP | Source and sink. FTP and Git SSH do not supply SFTP. |
| Salesforce | CRM reads and keyed upsert |
| Shopify | Commerce data; qualify writes per workflow |
| Google Analytics 4 | Reporting source-only; configuration writes excluded |
| Zendesk | Support data |
| Intercom | Contacts, companies and conversations |
| Jira Cloud | Projects/issues/bounded changelogs |
| Notion | Structured source |
| Pipedrive, Zoho CRM | CRM reads and approved updates/upserts |
| Microsoft Dynamics 365 Sales | Dataverse reads and approved updates |
| Oracle NetSuite, SAP S/4HANA | ERP reads and bounded approved writes |
| Odoo, Attio, monday CRM | Reads and bounded approved updates |
| Open Mercato | Native connector discovery. See the shared HTTP order check above. |
| Google Ads, Meta Ads, QuickBooks, Xero | Discovery candidates only; no accepted native operation contract |

## Gaps and promotion

Existing preview operations can be implemented and evaluated without qualifying
the entire portfolio. Promotion applies only to the stated operation/auth scope.

* Every Preview scope needs a current, exact-candidate provider record and a
  reviewed readiness checklist before moving to Supported. Historical evidence
  above has missing dates/versions; link or rerun bounded acceptance to fill them.
* Workspace public OAuth approval is separate. Docs/Slides need their
  own current-candidate hosted acceptance; the historical native record and
  Sheets/Drive acceptance cannot substitute.
* Explicit FTPS still needs a stable release check on an external server.
  SFTP is planned separately.
* S3 automatic AssumeRole lifecycle and advanced object options remain future work.
  Supply access keys and a session token when the provider requires one.
* BigQuery additional auth/load helpers remain future work. Snowflake bulk loads,
  merge helpers, OAuth/key-pair modes and public pagination remain unsupported.
* Advanced file spreadsheet behavior and HTTP health and spreadsheet modes
  remain future work. For bounded per-record HTTP writes and recovery, see
  [Update HTTP records from rows](../getting-started/pipeline-specifications.md#update-http-records-from-rows).
* CDC strategy remains future work. Shared checkpoints alone cannot qualify CDC,
  delete propagation, late-update completeness or automatic synchronization.

For each connector PR, review connection tests (including draft and stored
credential changes), introspection/cache failure behavior, parameter binding,
credential encryption/redaction and renewal/revocation, source/sink enforcement,
payload compatibility, pagination/throttling, cancellation/size/time/concurrency
limits and replay/recovery. Require meaningful deterministic success and failure
coverage. Each applicable item needs implementation/test evidence or an explicit
accepted limitation. Unresolved safety, auth lifecycle or write semantics keep
that scope Beta or unsupported. Update catalog, UI/CLI projections,
connector guide and this matrix together when their public facts change.

### Public launch wording

Name the workflow, its catalog maturity, the advertised credential and provider
modes, and the limits that affect the outcome. Link the connector guide and its
evidence. Use Supported for maturity and live mode for the provider environment.

See [Keep an invoice table current](../getting-started/pipeline-specifications.md#keep-an-invoice-table-current)
for an example of documenting a pipeline's maturity, limits and promotion gaps.
