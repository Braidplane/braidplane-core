"""Read a frozen binlog range with the capture account on a private MySQL fixture."""

import os
import re
import subprocess
import tempfile
import time
from pathlib import Path


def probe(root):
    # No inherited client credentials, login paths, shared data or TCP listener.
    env = {"HOME": str(root), "TMPDIR": str(root), "PATH": os.environ["PATH"]}

    def run(args, *, check=True, sql=None):
        result = subprocess.run(args, cwd=root, env=env, input=sql, text=True,
                                capture_output=True, timeout=30)
        if check and result.returncode:
            raise RuntimeError(f"{args[0]} failed: {result.stderr[-1500:]}")
        return result

    for name in ("mysql", "mysqlbinlog", "mysqld"):
        version = run([name, "--no-defaults", "--version"]).stdout.strip()
        if not re.search(r"\bVer 26\.10\.0\b", version):
            raise RuntimeError(f"Expected {name} 26.10.0, got {version}")

    socket = root / "mysql.sock"
    server = ["mysqld", "--no-defaults", f"--datadir={root / 'data'}", f"--socket={socket}",
              f"--pid-file={root / 'server.pid'}", f"--tmpdir={root}", "--secure-file-priv=NULL",
              "--skip-networking", "--mysqlx=OFF", "--server-id=545", "--log-bin=cdc-bin",
              "--binlog-row-image=FULL"]
    client = ["--no-defaults", "--no-login-paths", "--protocol=SOCKET", f"--socket={socket}"]
    admin = ["mysql", *client, "--batch", "--skip-column-names", "--user=root", "--skip-password"]
    reader = ["mysql", *client, "--batch", "--skip-column-names", "--user=capture", "--skip-password"]
    run([*server, "--initialize-insecure"])
    with subprocess.Popen(server, cwd=root, env=env, stdout=subprocess.DEVNULL) as process:
        try:
            for _ in range(150):
                if process.poll() is not None:
                    raise RuntimeError("The disposable server stopped")
                if socket.exists() and run(admin, check=False, sql="SELECT 1;").returncode == 0:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("Private MySQL socket did not become ready")
            run(admin, sql="""
                CREATE DATABASE sample;
                CREATE TABLE sample.items (id INT PRIMARY KEY, price INT NOT NULL) ENGINE=InnoDB;
                CREATE TABLE sample.other LIKE sample.items;
                CREATE USER capture@localhost;
                GRANT SELECT ON sample.items TO capture@localhost;
                GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO capture@localhost;
                FLUSH BINARY LOGS;
            """)
            identity = run(reader, sql="SELECT CURRENT_USER(), @@skip_networking, @@binlog_row_image;")
            assert identity.stdout.strip() == "capture@localhost\t1\tFULL"
            denied = run(reader, check=False, sql="SELECT * FROM sample.other;")
            assert denied.returncode and "command denied" in denied.stderr
            decoder = ["mysqlbinlog", *client, "--user=capture", "--skip-password",
                       "--read-from-remote-server", "--base64-output=DECODE-ROWS", "--verbose"]

            def position():
                file, offset, *_ = run(reader, sql="SHOW BINARY LOG STATUS;").stdout.split("\t")
                return file, int(offset)

            def read(start, end):
                file, lower = start
                assert file == end[0] and 4 <= lower < end[1] <= lower + 65536
                result = run([*decoder, f"--start-position={lower}", f"--stop-position={end[1]}", file])
                lines = result.stdout.splitlines()
                commits = [int(m[1]) for line in lines if (m := re.search(r"end_log_pos (\d+).*Xid =", line))]
                return [line for line in lines if line.startswith("###")], commits

            start = position()
            run(admin, sql="INSERT INTO sample.other VALUES (7,70); INSERT INTO sample.items VALUES (1,10);")
            inserted = position()
            run(admin, sql="BEGIN; UPDATE sample.items SET price=99; ROLLBACK;"
                "BEGIN; UPDATE sample.items SET price=11; INSERT INTO sample.items VALUES (2,20); COMMIT;")
            committed = position()
            run(admin, sql="DELETE FROM sample.items WHERE id=1;")
            deleted = position()
            rows, commits = read(start, inserted)
            assert len(commits) == 2 and commits[-1] == inserted[1], commits
            assert rows == [
                "### INSERT INTO `sample`.`other`", "### SET", "###   @1=7", "###   @2=70",
                "### INSERT INTO `sample`.`items`", "### SET", "###   @1=1", "###   @2=10",
            ]
            batch, commits = read(inserted, committed)
            assert commits == [committed[1]], commits
            assert batch == [
                "### UPDATE `sample`.`items`", "### WHERE", "###   @1=1", "###   @2=10",
                "### SET", "###   @1=1", "###   @2=11",
                "### INSERT INTO `sample`.`items`", "### SET", "###   @1=2", "###   @2=20",
            ], batch
            # A decoder can print rows before seeing a commit. Cut the
            # stream immediately after the update in the two-row transaction.
            events = run(reader, sql=f"SHOW BINLOG EVENTS IN '{inserted[0]}' FROM {inserted[1]};")
            cut, = (int(line.split("\t")[4]) for line in events.stdout.splitlines() if "\tUpdate_rows\t" in line)
            partial, commits = read(inserted, (inserted[0], cut))
            assert partial == batch[:batch.index("### INSERT INTO `sample`.`items`")] and not commits, (partial, commits)
            assert read(inserted, committed) == (batch, [committed[1]])
            rows, commits = read(committed, deleted)
            assert commits == [deleted[1]], commits
            assert rows == [
                "### DELETE FROM `sample`.`items`", "### WHERE", "###   @1=1", "###   @2=11",
            ]
            print("capture read both tables, printed a partial transaction at the cut, "
                  "repeated one complete transaction and resumed at the delete")
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run the fixture with Python assertions enabled")
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        probe(Path(directory))
    print("PASS mysql_reader")
