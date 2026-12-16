# Database change capture experiment

[Core issue #248](https://github.com/Braidplane/braidplane-core/issues/248) evaluates a
source contract for changes that must survive a reader interruption. The existing
bounded query operations depend on watermarks or filters. Those operations do not
provide a retained record of deleted rows.

## Decision

Start with PostgreSQL logical decoding via `pgoutput` in a separate adapter issue.
Limit the first adapter to one PostgreSQL primary, database, operator-managed
publication, persistent logical slot, and ordinary table with a stable primary key.
Capture committed INSERT, UPDATE, and DELETE for the selected table. Use a slot-linked
initial snapshot and resume from a durable transaction end LSN. The PostgreSQL
fixture paired its snapshot and log without taking a global write lock.

Require an operator to approve the replication account and the database it can
access. PostgreSQL has no publication ACL, so publication membership alone cannot
isolate the stream from a replication-capable user. Require an explicit fresh
snapshot after history loss or a source identity change. Cap WAL retention and
monitor slot state and lag. Keep failover, two-phase commit, schema changes, RLS
tables, TRUNCATE, and broad publication discovery outside the first adapter.
[PostgreSQL replication security](https://www.postgresql.org/docs/18/logical-replication-security.html) ·
[Replication slots](https://www.postgresql.org/docs/18/view-pg-replication-slots.html)

The [MySQL follow-up](#mysql-single-table-handoff) replaces the global read
lock with a table lock. Instance-wide log access and safe recovery after
a log reset remain concerns. The [MongoDB follow-up](#mongodb-snapshot-and-restart)
tested a reader-selected snapshot and a collection replacement. See the [MongoDB guide](../../docs-public/connectors/mongodb.md) for the
operations available in a source build.

## dlt comparison

dlt's verified PostgreSQL source also uses `pgoutput`, a publication, a logical
slot, and the slot's exported snapshot for its direct initial load. It reads
changes in scheduled runs, keeps batches on transaction boundaries, and confirms
the saved LSN to PostgreSQL when the next run starts. This supports the same
checkpoint ordering proposed here. dlt documents that it can log and continue
when a slot is ahead of the saved position. The proposed Core adapter should
stop in that case because the missing changes may be unrecoverable.
[dlt PostgreSQL replication](https://dlthub.com/docs/dlt-ecosystem/verified-sources/pg_replication) ·
[dlt streaming implementation](https://github.com/dlt-hub/verified-sources/blob/master/sources/pg_replication/helpers.py)

dlt's documented MySQL source uses cursor-filtered SQL queries. Its verified
MongoDB source reads collections with `find()` and supports field-based
incremental filters. Those sources give no binlog position or change-stream
resume token for this experiment. This comparison comes from dlt's documentation
and source code. The fixture runner exercises the database interfaces directly.
[dlt SQL source configuration](https://dlthub.com/docs/dlt-ecosystem/verified-sources/sql_database/configuration) ·
[dlt MongoDB source](https://github.com/dlt-hub/verified-sources/blob/master/sources/mongodb/helpers.py)

## Reproduce locally

From the repository root, with Docker connected to a local daemon and Python 3:

```sh
python3 doc/cdc-experiment/run.py all
```

Pass `postgres`, `mysql`, or `mongo` to run a single probe. The runner pins the
images by digest, starts uniquely named containers with no Docker network or
published ports, and removes those containers and their anonymous volumes on exit.
It uses only synthetic data and fixture identities. Keep Python assertions enabled.
A successful run prints a `PASS` line for every selected engine. Positions, tokens,
and source identities vary per run.

The seed row or document has key `0`. Each writer inserts key `1` beyond the
snapshot boundary, with the snapshot read still pending. The reader sees and leaves
that insert unacknowledged and ends the read. The writer then updates and deletes
key `1`. A fresh reader first uses the old checkpoint, then opens again from the
insert's committed position or event token. Each probe then makes the original
history unavailable and verifies that the old checkpoint fails.

## Observations

| Engine | Position and observed order | Snapshot handoff | Retention test |
| --- | --- | --- | --- |
| PostgreSQL 18.6 | `pgoutput` sent BEGIN, change, COMMIT for each write in commit order. COMMIT carries a commit LSN and a separate end LSN. Acknowledging the insert's end LSN left only update and delete on the next peek. | `CREATE_REPLICATION_SLOT … (SNAPSHOT 'use')` bound a repeatable-read scan to the slot's consistent point. The snapshot contained key `0` and the slot delivered the concurrent insert. | A zero `max_slot_wal_keep_size`, WAL segment switches, and checkpoints left the slot `lost` with `wal_removed`. The next peek failed. |
| MySQL 9.4.0 | One binlog file carried `Write_rows`, `Update_rows`, and `Delete_rows`, each followed by an `Xid` commit. Reopening at the insert commit's `End_log_pos` returned the update and delete transactions. | An admin acquired `FLUSH TABLES WITH READ LOCK`. The reader established an InnoDB repeatable-read snapshot and recorded the binlog position before the admin unlocked. The snapshot contained key `0` after the concurrent insert committed. | The admin rotated the log and purged the old file. Reading the original position failed with a missing-log error. |
| MongoDB 8.2.12 | A collection change stream returned insert, update, and delete for key `1`. Reopening with `resumeAfter` on the insert token returned the same update and delete tokens as replay from the old checkpoint. The update carried a field delta and the delete carried a document key. | A snapshot read at majority-write time `T` returned key `0`. The reader observed the seed insert again because `startAtOperationTime: T` is inclusive. It then received the concurrent insert. A fixed-time snapshot already includes the boundary writes. | Unrelated writes advanced the oldest entry of a 16 MiB oplog past the saved token. `resumeAfter` failed with code 286 (`ChangeStreamHistoryLost`). |

One complete run on Core base `01fb1342` recorded these positions:

| Engine | Snapshot boundary | Insert | Update | Delete |
| --- | --- | --- | --- | --- |
| PostgreSQL | `0/1BDFC00` | `0/1BDFCB8` | `0/1BDFD38` | `0/1BDFDA8` |
| MySQL, `cdc-bin.000003` | `1688` | `1979` | `2293` | `2583` |
| MongoDB, event timestamps for reading the trace | `Timestamp(1795791102, 6)` | `Timestamp(1795791102, 7)` | `Timestamp(1795791102, 8)` | `Timestamp(1795791102, 9)` |

The PostgreSQL and MySQL rows report transaction ends for the three writes.
The MongoDB timestamps identify the events in the trace. The runner logs and
compares each full resume token.

PostgreSQL's probe used a replication-protocol connection to create the slot and
the SQL decoding interface to peek and advance it. MySQL's probe used
`SHOW BINLOG EVENTS` to read actual binlog event headers and transaction ends.
It did not read raw row images or open a live dump stream. MongoDB used a
single-node replica set and new change-stream cursors on reconnect.
[PostgreSQL protocol](https://www.postgresql.org/docs/18/protocol-replication.html) ·
[PostgreSQL message layouts](https://www.postgresql.org/docs/18/protocol-logicalrep-message-formats.html) ·
[MySQL binlog event inspection](https://dev.mysql.com/doc/refman/8.4/en/show-binlog-events.html) ·
[MongoDB change streams](https://www.mongodb.com/docs/manual/changestreams/) ·
[MongoDB snapshot reads](https://www.mongodb.com/docs/manual/reference/read-concern-snapshot/)

## MySQL single-table handoff

For [#545](https://github.com/Braidplane/braidplane-core/issues/545), I tested
one InnoDB table with an integer primary key and full row images. The fixture
uses MySQL 26.7.0. Run it separately with Python 3.12, local Docker and
`mysqlbinlog` 26.10.0 on the host.

```sh
python3.12 doc/cdc-experiment/mysql_table.py
```

A second session took a [read lock](https://dev.mysql.com/doc/refman/8.4/en/lock-tables.html)
on `sample.items` with autocommit off. It had `LOCK TABLES` on the sample
database and `SELECT` on that table. The reader opened a repeatable-read
[consistent snapshot](https://dev.mysql.com/doc/refman/8.4/en/commit.html)
and recorded the binary log file and position. A write to the selected table
timed out while a write to another table succeeded. The lock holder committed
and unlocked. An insert then committed before the scan finished. The snapshot
still contained only the seed row.

A fresh reader started at the end of the insert transaction. It saw the
update, a rotation and the delete in the next log. After the fixture admin
purged the original log, the saved position failed. The fixture also copied
the two closed logs to a temporary directory. The offline decoder recovered
the update's old and new values and the delete key. A rolled-back update
never appeared.

A reset can be harder to spot than a purge. On the disposable server,
the fixture reset the binary logs and transaction IDs, then wrote a
different history. The server UUID, server ID, executed GTID set, log
filename and byte offset all matched the saved checkpoint. The original
insert used key `1`. Its replacement used key `2`. Resuming at the old
position returned the update to key `2` and skipped its insert.

After a reset, stop the reader and take a fresh snapshot. If the operator
cannot rule out a reset since the checkpoint, those matching values alone
cannot establish continuity.

**Deployment limit.** The capture user could not select from `sample.other`,
yet its table map appeared in the log. The reader still needed global
replication grants. A table filter cannot restrict the log at the source.
Consider this approach only for an operator who can authorize instance-wide
log access and briefly block writes to the selected table.

### Decode as the capture user

[The second probe](mysql_reader.py) uses Python 3.12 and local copies of
`mysqld`, `mysql` and `mysqlbinlog`, all at 26.10.0. Run it as a regular
user on a Unix host. It starts a fresh server in a private temporary
directory with TCP disabled. Both clients use its Unix socket.

```sh
python3.12 doc/cdc-experiment/mysql_reader.py
```

The capture account could decode the values in `sample.other` even though
`SELECT` failed. The earlier probe saw only the table name through
`SHOW BINLOG EVENTS`.

One transaction updated key `1` and inserted key `2`. Stopping after the
update printed the new price without a commit marker. A reader that saves
that offset can split a transaction. Starting again at the previous commit
returned both changes and their shared commit position. A later delete
appeared only when the reader moved the upper bound forward. The rolled-back
price never appeared.

These probes use small, known log ranges. Core still needs a reader that
bounds memory and time, discards partial transactions and stops when log
continuity is uncertain. Neither probe enables a pipeline source.

## Grants used

Each capture identity completed the snapshot and log read, and its attempt to
delete source data was denied.

| Engine | Capture identity | Operator actions |
| --- | --- | --- |
| PostgreSQL | `LOGIN REPLICATION`, database `CONNECT`, schema `USAGE`, and table `SELECT`. The replication connection must pass the server's database authentication rules. | Own the table/publication setup and enable logical WAL. Cap and monitor slot retention, and arrange explicit slot removal when retiring the reader. |
| MySQL | Global `REPLICATION SLAVE` for binary log reads, global `REPLICATION CLIENT` for `SHOW BINARY LOG STATUS`, and `SELECT` on the snapshot table. A table-level grant does not scope the replication log. | Configure row logging. The separate account holding the tested global read lock needs `FLUSH_TABLES` or `RELOAD`. Rotation and purge in the probe ran as fixture admin. |
| MongoDB | Custom role with `find` and `changeStream` on just `sample.items`. | Configure a replica set and create the role. Oplog reads and writes used for the expiry test ran as fixture admin. |

[PostgreSQL replication grants](https://www.postgresql.org/docs/18/logical-replication-security.html) ·
[MySQL snapshot coordinates](https://dev.mysql.com/doc/refman/8.4/en/replication-howto-masterstatus.html) ·
[MySQL position grants](https://dev.mysql.com/doc/refman/8.4/en/show-binary-log-status.html) ·
[MySQL lock grants](https://dev.mysql.com/doc/refman/8.4/en/flush.html) ·
[MongoDB change-stream access](https://www.mongodb.com/docs/manual/changestreams/#access-control)

## When to advance a checkpoint

Save the snapshot boundary with the completed snapshot. After the handoff, advance
only when the reader can recover all accepted changes through the new position
after a crash, including deletes. If durable capture and its checkpoint are
separate writes, commit the capture first. A failure between the two writes must
allow replay from the older checkpoint. Treat loss of history as a stop that
requires an explicit recovery decision. Starting at the latest position after a
lost checkpoint would skip the missing interval.

- **PostgreSQL.** Persist the transaction's end LSN only after every accepted
  change in that committed transaction is durable. Send slot flush feedback after
  persisting that checkpoint. Fence the checkpoint to the source, database,
  publication, and slot, and reject a slot confirmed ahead of the reader's durable
  position. Server crash recovery can rewind a slot's reported position and
  produce duplicates. [PostgreSQL logical decoding](https://www.postgresql.org/docs/18/logicaldecoding-explanation.html) ·
  [Replication start and feedback](https://www.postgresql.org/docs/18/protocol-replication.html)
- **MySQL.** Persist the file and commit event's end position together as the next
  start coordinate. Fence to stream identity and prove log continuity across
  rotation. A server UUID by itself cannot identify a reset log generation. Size
  binlog retention for snapshot time and outages. [MySQL log coordinates](https://dev.mysql.com/doc/refman/8.4/en/replication-howto-masterstatus.html) ·
  [Binlog purge](https://dev.mysql.com/doc/refman/8.4/en/purge-binary-logs.html)
- **MongoDB.** Persist the full BSON token for the last durably accepted event,
  with the source and original watch scope/options. Use `resumeAfter` with the
  same pipeline and options. A post-batch token is safe only once preceding events
  through that position are durable. An invalidation such as a collection drop
  ends the stream. Treat opening a replacement collection as an explicit new
  handoff. [MongoDB resume behavior](https://www.mongodb.com/docs/manual/changestreams/#resume-a-change-stream)

## MongoDB snapshot and restart

On 15 December 2026 UTC, the [#544](https://github.com/Braidplane/braidplane-core/issues/544)
fixture ran against MongoDB 8.2.12 on a single-node replica set. The reader
had only `find` and `changeStream` on `sample.items`. A separate writer
made majority-acknowledged changes.

1. The reader asked for a snapshot without supplying a time. It kept the
   server's `atClusterTime` and stopped after one row. The writer inserted
   key 5, updated key 2 and deleted key 3.
2. A fresh reader restarted the scan at that timestamp. Four one-row batches
   returned keys 0, 2, 3 and 4 with their original values. The reader discarded
   the interrupted scan. It never combined pages from different snapshots.
3. The reader opened a stream at the snapshot time and skipped events through
   that instant. It saw the insert and update. Reopening with the update's
   full token returned the delete with `documentKey._id` 3.
4. The writer dropped the collection and recreated it under the same name.
   Resuming from the delete returned `drop` and `invalidate`. After oplog
   rollover, the old token failed with `ChangeStreamHistoryLost` (286).
   A separate fresh snapshot contained only the replacement row.

Stop on invalidation or history loss. Reconcile the destination before starting
a new baseline. A replacement collection can reuse a deleted key. Advance
a token only after the destination accepts all changes through it.

### What the Core reader checks

The [MongoDB connector guide](../../docs-public/connectors/mongodb.md#read-changes-from-one-collection)
covers the bounded `collection_changes` read. The adapter also needs
`listCollections` on the database to check the collection identity.

In a [separate broker test](https://github.com/Braidplane/braidplane-core/issues/544#issuecomment-7767573363),
the snapshot and an empty window replayed unchanged after later writes.
The next window returned an update and a delete. The delete kept the
original document key and had no payload. After oplog loss or collection
replacement, the broker returned an error and no rows.

To check how Core passes a cursor between workers, run this test with Docker
available. It uses a disposable PostgreSQL queue and a simulated MongoDB
reader. The second worker reports an expired position. The caller gets
`source_query_invalid` without the private cursor.

```sh
bash scripts/go-toolchain.sh test -count=1 -run '^TestMongoCaptureAcrossWorkers$' ./service/executionbroker/e2e
```

These checks don't cover replica set failover or sharded clusters.

## PostgreSQL snapshot and feedback

The [handoff test](../../connector/sql/postgres/e2e/replication_test.go) for
[#270](https://github.com/Braidplane/braidplane-core/issues/270) uses a
disposable PostgreSQL 18.6 primary. Run it from the repository root with
Docker available.

```sh
bash scripts/go-toolchain.sh test -race -count=1 ./connector/sql/postgres/e2e -run '^TestPGOutputHandoff$'
```

The test imports the snapshot that PostgreSQL exported when it created
the slot. A writer then inserts a row, updates it and deletes a different
row in one transaction. A second transaction inserts another row.
The snapshot still contains the original 1,100 rows.

Disconnect before saving progress and the first transaction arrives again,
including the deleted key. Reconnect from its end position and only the
second insert arrives. The test checks that PostgreSQL acknowledges the
saved position and leaves the second insert unacknowledged. This
test keeps the position in memory. Core has no public PostgreSQL change
source yet.

### Check what survives a rollback

With Docker running, run these tests from the repository root. They use
disposable databases and synthetic rows.

```sh
bash scripts/go-toolchain.sh test -race -count=1 ./service/pipelineruntime/internal/capture/e2e -run '^Test(FeedbackAfterCommit|RecoverCaptureClaim|ReadRejectsReplacedClaim)$'
```

The [feedback test](../../service/pipelineruntime/internal/capture/e2e/feedback_test.go)
keeps the slot on one server and Core’s encrypted batch and checkpoint on
another. The source inserts key `2` and deletes key `1` in one transaction.

1. Core saves both changes, then rolls back the transaction that holds the
   checkpoint. The slot still confirms the snapshot position.
2. The next read returns the same batch. This time Core commits it. The
   slot still shows the old position because the reader has disconnected.
3. The next read finds no new rows. It acknowledges the committed position
   and the slot catches up.

The test then drops the slot, inserts key `3` and creates a slot with
the old name. The replacement starts past the saved position. Core refuses
to resume and keeps the original checkpoint. A fresh snapshot on a new
slot contains keys `2` and `3`. After Core saves that snapshot, the next
read returns no changes.

If you lose a slot, reconcile the destination before starting over. A new
snapshot shows current rows. It cannot tell you which rows disappeared
during the gap.

A disconnected reader can still have a batch in flight. Stop the old
worker and prevent it from restarting before replacing its claim. The
[recovery test](../../service/pipelineruntime/internal/capture/e2e/store_test.go)
rejects a replacement if the checkpoint changed after inspection. Inspect
the latest checkpoint before trying again. If the claim changes before the
[reader’s final ownership check](../../service/pipelineruntime/internal/capture/e2e/read_test.go),
the reader discards the late batch. Replacing the claim cannot recall rows
the worker already received.

### What fits in one read

The private reader copies up to 10,000 rows in pages of 500. The copy
has 30 seconds and an 8 MiB budget that includes space for row and column
headers. A failed or interrupted copy returns no snapshot.

For changes, the reader fixes the upper bound at the primary’s flushed
WAL position before streaming. It allows up to 30 seconds and 10,000 row
changes per read. It checks the 8 MiB limit separately for replication
messages and decoded row images. A transaction that crosses a row or
byte limit stays out of the result. The reader can return earlier complete
transactions. If the first transaction alone is too large, the read fails.

The SQL result, including JSON encoding and column names, must also fit
within 8 MiB. A smaller configured row or response limit applies to the
result. If conversion fails or the read times out, keep the previous
checkpoint. A retry starts there even if the socket received more data.

### Replay two changes to the same key

The handoff test inserts key `1101` at price `1` and updates it to `2`
in the same transaction. Both changes have the same transaction end
position. To keep the last price, the [SQL sink test](../../connector/sql/postgres/e2e/replication_sink_test.go)
orders changes by end position and then by their order within the transaction.
It writes only the last change for each key.

The transaction also deletes key `1`. The test first rejects the new price
with a destination constraint. That rolls back the deletion in the same SQL
statement. Key `1` keeps its original value and position, and key `1101`
is absent. After removing the constraint, the test retries the same batch.

The destination keeps key `1`, a
deletion flag and the last position. Otherwise an older snapshot could
bring the row back. Repeating the transaction and then the original
snapshot updates zero rows. Key `1` stays deleted and key `1101` keeps
price `2`.

This example keeps the latest state of each key. An audit log would need
to retain each change. Compare positions only within one continuous source
history.

### Check the capture setup

Use one approved replication account and a dedicated slot for one reader.
See [Grants used](#grants-used). A publication cannot isolate tenants.
Use a database the account is allowed to read. Keep other readers and
operators from changing the slot or publication while capture is active.

The private reader records the login’s PostgreSQL role ID when it checks
the source. A replacement role with the same name and grants has a different
ID. The reader stops before it sends feedback for the old slot. Review the
new account and start a fresh snapshot with a new slot. Follow the
[retirement steps](#monitor-and-retire-the-slot) for the old slot.
Earlier experimental checkpoints lack the role ID and also need a fresh
snapshot.

The handoff test needs all columns, a stable primary key and
`REPLICA IDENTITY FULL`. Publish inserts, updates, deletes and truncates
for that table alone. The reader needs to see a truncate so it can stop.
An omitted delete leaves no trace in the stream. Even the commit positions
can match those of a complete publication.

### Monitor and retire the slot

Choose a finite [WAL retention limit](https://www.postgresql.org/docs/18/runtime-config-replication.html#GUC-MAX-SLOT-WAL-KEEP-SIZE)
that covers the initial copy and expected outages at peak WAL volume.
PostgreSQL applies the limit at checkpoints. Monitor free disk space
separately. A quiet table can still retain WAL from other activity.

Inspect [pg_replication_slots](https://www.postgresql.org/docs/18/view-pg-replication-slots.html)
on the primary. Replace the sample slot name with the one assigned to the reader.

```sql
SELECT active, wal_status, invalidation_reason, safe_wal_size,
       confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
FROM pg_replication_slots
WHERE slot_name = 'capture_slot';
```

Compare retained bytes with the disk budget. Alert while `safe_wal_size`
still covers the time needed to respond. A null value can mean unlimited
retention or a lost slot. Check the slot state before deciding what to do.

Stop if the slot is missing, invalidated, unreserved, lost or ahead of the
saved transaction end. Check the source identity and publication history.
If you cannot prove continuity, reconcile the destination and start a fresh
snapshot. Advancing the slot to free space can skip undelivered changes.

To retire a slot, stop the reader and prevent restarts. Confirm the slot
is inactive and no recovery depends on it. Have its operator remove it,
then verify the query returns no rows. Retire the publication and access
only if no other reader uses them.

## Remaining checks

The [local pipeline test](https://github.com/Braidplane/braidplane-core/issues/546#issuecomment-7759046029)
used a temporary test binding and a dedicated destination. It checked the
slot and Core checkpoint after a rejected batch, then replayed a committed
write after run persistence failed. Repeat these checks through the broker
with operator-approved setup before enabling pipeline reads.
