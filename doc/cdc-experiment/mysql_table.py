"""Probe one InnoDB table on an isolated fixture. See README.md for prerequisites."""

import re
import select
import tempfile
from pathlib import Path

from run import MYSQL, command, fixture, mysql_session, show, wait_ready


def line(session, sql):
    session.stdin.write(sql + "\n")
    session.stdin.flush()
    if not select.select([session.stdout], [], [], 15)[0]:
        raise RuntimeError("Timed out waiting for fixture SQL")
    result = session.stdout.readline().strip()
    if not result:
        raise RuntimeError("Fixture SQL session ended")
    return result


def decode(run, first, start, insert_end, second, end):
    # Offline copies from the fixture admin verify payloads separately from
    # what the capture user can inspect with SHOW BINLOG EVENTS.
    tool = ["mysqlbinlog", "--no-defaults"]
    version = command(tool + ["--version"]).stdout.strip()
    if not re.search(r"\b26\.10\.0\b", version):
        raise RuntimeError(f"Expected mysqlbinlog 26.10.0, got {version}")
    show("decoder", version)
    with tempfile.TemporaryDirectory() as directory:
        for name in (first, second):
            assert re.fullmatch(r"cdc-bin\.[0-9]+", name)
            command(["docker", "cp", f"{run[-1]}:/var/lib/mysql/{name}", directory])

        def read(position):
            result = command(tool + ["--base64-output=DECODE-ROWS", "--verbose",
                                    f"--start-position={position}", f"--stop-position={end}",
                                    str(Path(directory, first)), str(Path(directory, second))])
            return [row for row in result.stdout.splitlines() if row.startswith("###")]

        full = read(start)
        resumed = read(insert_end)
        assert full == [
            "### INSERT INTO `sample`.`other`", "### SET", "###   @1=7", "###   @2='unrelated'",
            "### INSERT INTO `sample`.`items`", "### SET", "###   @1=1", "###   @2='inserted'",
        ] + resumed, full
        assert resumed == [
            "### UPDATE `sample`.`items`", "### WHERE", "###   @1=1", "###   @2='inserted'",
            "### SET", "###   @1=1", "###   @2='updated'",
            "### DELETE FROM `sample`.`items`", "### WHERE", "###   @1=1", "###   @2='updated'",
        ], resumed
        show("decoded replay", "one committed update and delete with key 1, no rolled-back row")


def probe():
    if not __debug__:
        raise RuntimeError("Run the fixture with Python assertions enabled")
    with fixture("mysql-table", ["MYSQL_ROOT_PASSWORD=cdc-fixture"], "--server-id=545",
                 "--log-bin=cdc-bin", "--binlog-row-image=FULL") as run:
        admin = run + ["env", "MYSQL_PWD=cdc-fixture", *MYSQL, "-uroot"]
        reader = run + ["env", "MYSQL_PWD=cdc-reader", *MYSQL, "-ucapture"]
        locker = run + ["env", "MYSQL_PWD=cdc-lock", *MYSQL, "-ulocker"]
        wait_ready(admin, "SELECT 1;")
        command(admin, input="""
            CREATE DATABASE sample;
            CREATE TABLE sample.items (id INT PRIMARY KEY, value VARCHAR(32) NOT NULL) ENGINE=InnoDB;
            CREATE TABLE sample.other LIKE sample.items;
            INSERT INTO sample.items VALUES (0,'seed');
            CREATE USER capture@'127.0.0.1' IDENTIFIED BY 'cdc-reader';
            CREATE USER locker@'127.0.0.1' IDENTIFIED BY 'cdc-lock';
            GRANT SELECT ON sample.items TO capture@'127.0.0.1', locker@'127.0.0.1';
            GRANT LOCK TABLES ON sample.* TO locker@'127.0.0.1';
            GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO capture@'127.0.0.1';
            FLUSH BINARY LOGS;
        """)
        show("version and row image", command(reader, input="SELECT VERSION(),@@binlog_row_image;").stdout.strip())
        denied = command(reader, input="SELECT * FROM sample.other;", check=False)
        assert denied.returncode and "command denied" in denied.stderr, denied

        with mysql_session(locker) as lock, mysql_session(reader) as snapshot:
            assert line(lock, "SET autocommit=0; LOCK TABLES sample.items READ; SELECT 'locked';") == "locked"
            boundary = line(snapshot, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ;"
                          "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY; SHOW BINARY LOG STATUS;")
            filename, start, *_ = boundary.split("\t")
            blocked = command(admin, input="SET lock_wait_timeout=1; INSERT INTO sample.items VALUES (1,'blocked');",
                              check=False)
            assert blocked.returncode and "Lock wait timeout" in blocked.stderr, blocked
            command(admin, input="INSERT INTO sample.other VALUES (7,'unrelated');")
            lock.communicate("COMMIT; UNLOCK TABLES;\n", timeout=15)
            assert lock.returncode == 0
            command(admin, input="INSERT INTO sample.items VALUES (1,'inserted');")
            data, _ = snapshot.communicate("SELECT * FROM sample.items ORDER BY id; COMMIT;\n", timeout=15)
            assert snapshot.returncode == 0 and data.strip() == "0\tseed", data
            show("table lock", "selected write waited, unrelated write committed, snapshot held only the seed")

        def status():
            file, pos, *_ = command(reader, input="SHOW BINARY LOG STATUS;").stdout.split("\t")
            return file, pos

        def identity():
            return command(reader, input="SELECT @@server_uuid, @@server_id, @@gtid_mode, @@global.gtid_executed;").stdout.strip()

        first, insert_end = status()
        original_identity = identity()
        assert first == filename
        command(admin, input="START TRANSACTION; UPDATE sample.items SET value='rolled-back' WHERE id=1; ROLLBACK;"
                "UPDATE sample.items SET value='updated' WHERE id=1; FLUSH BINARY LOGS;")
        second, _ = status()
        assert first != second
        command(admin, input="DELETE FROM sample.items WHERE id=1;")
        last, end = status()
        assert last == second
        command(admin, input="FLUSH BINARY LOGS;")

        def events(file, pos):
            return command(reader, input=f"SHOW BINLOG EVENTS IN '{file}' FROM {pos};").stdout.splitlines()

        original = events(first, start)
        resumed = events(first, insert_end)
        assert any("sample.other" in row for row in original), original
        assert resumed and resumed == original[-len(resumed):]
        assert resumed[0].split("\t")[1] == insert_end
        assert [r.split("\t")[4] for r in original[:-len(resumed)] if "\tXid\t" in r][-1] == insert_end
        assert resumed[-1].split("\t")[2] == "Rotate" and second in resumed[-1], resumed
        assert len([r for r in resumed if "\tUpdate_rows\t" in r]) == 1
        assert len([r for r in resumed if "\tXid\t" in r]) == 1
        tail = events(second, "4")
        assert any("\tDelete_rows\t" in r for r in tail)
        assert [r.split("\t")[4] for r in tail if "\tXid\t" in r] == [end]
        show("reader", f"{first}:{start} -> {insert_end} -> {second}:{end}")
        show("grant boundary", "SELECT denied on other, but its table map appeared in the reader's log")
        decode(run, first, start, insert_end, second, end)
        command(admin, input=f"PURGE BINARY LOGS TO '{second}';")
        expired = command(reader, input=f"SHOW BINLOG EVENTS IN '{first}' FROM {insert_end};", check=False)
        assert expired.returncode and "Could not find target log" in expired.stderr, expired
        show("purged position", "refused")

        # Only the disposable server created above. Recreate the first log
        # with equally sized events but a different committed item.
        assert re.fullmatch(r"cdc-bin\.[0-9]+", first)
        number = int(first.split(".")[1])
        assert number > 1
        uuid, _, mode, executed = original_identity.split("\t")
        interval = re.fullmatch(re.escape(uuid) + r":1-([0-9]+)", executed)
        assert mode == "ON" and interval, executed
        # The two inserts below must finish at the old GTID and byte offset.
        before = int(interval[1]) - 2
        assert 0 < before <= 100
        seed = "".join(f"INSERT INTO sample.other VALUES ({100 + i},'seed');" for i in range(before))
        command(admin, input=f"RESET BINARY LOGS AND GTIDS TO {number - 1};" + seed + "FLUSH BINARY LOGS;")
        assert status() == (first, start)
        command(admin, input="INSERT INTO sample.other VALUES (8,'unrelated');")
        command(admin, input="INSERT INTO sample.items VALUES (2,'replaced');")
        replacement = identity()
        assert replacement == original_identity, replacement
        assert status() == (first, insert_end)
        assert command(reader, input="SELECT value FROM sample.items WHERE id=2;").stdout.strip() == "replaced"
        command(admin, input="UPDATE sample.items SET value='later' WHERE id=2;")
        reused = events(first, insert_end)
        assert reused and reused[0].split("\t")[1] == insert_end, reused
        assert [row.split("\t")[2] for row in reused if "_rows" in row] == ["Update_rows"], reused
        show("log reset", f"same UUID, server ID, executed GTIDs and {first}:{insert_end}; resume skipped the new insert")


if __name__ == "__main__":
    probe()
    show("PASS", "mysql_table")
