package pgoutput

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
)

var errReader = xerror.New(xerror.KindUnavailable, "PGOUTPUT_READER", "could not reserve the PostgreSQL capture session")

// LockReader serializes cooperating readers before slot inspection and
// through the final feedback message. Use a fresh, dedicated replication
// connection for each attempt. Close it even on failure. Never pool it,
// unlock it early or use a different connection for feedback.
//
// After locking, verify the database, slot and publication and obtain a
// fresh Core claim before streaming. This database-local lock cannot fence
// external consumers or establish that a slot has not been recreated.
func LockReader(ctx context.Context, conn *pgx.Conn, slot string) error {
	if conn == nil || conn.IsClosed() || conn.Config().RuntimeParams["replication"] != "database" ||
		!validIdentifier(slot) {
		return errReader
	}
	var held bool
	err := conn.QueryRow(ctx, readerSQL, pgx.QueryExecModeSimpleProtocol, slot).Scan(&held)
	if err != nil {
		return errReader.With(err)
	}
	if !held {
		return errReader
	}
	return nil
}

// Advisory locks are reentrant. Reject a reused session even when it
// already holds the desired lock. A hash collision only blocks a reader.
const readerSQL = `
SELECT pg_catalog.pg_try_advisory_lock(
    pg_catalog.hashtextextended('braidplane/pgoutput/' || $1::text, 0)
)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_locks
    WHERE pid = pg_catalog.pg_backend_pid() AND locktype = 'advisory' AND granted
)`
