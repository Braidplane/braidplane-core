package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

// Test the handoff on the wire. The local variables simulate durable storage.
// Only the disposable PostgreSQL fixture owns this slot and publication.
func TestPGOutputHandoff(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cfg := getTestConfig()
	adminConfig, err := pgx.ParseConfig(fmt.Sprintf("host=localhost port=%d dbname=%s user=%s password=%s sslmode=disable connect_timeout=5", cfg.Port, cfg.Database, cfg.User, cfg.Password))
	require.NoError(t, err)
	adminConfig.MaxProtocolMessageBodyLen = 8 << 20
	readerConfig := adminConfig.Copy()
	readerConfig.User, readerConfig.Password = "handoff_reader", rand.Text()
	streamConfig := readerConfig.Copy()
	streamConfig.RuntimeParams["replication"] = "database"
	streamConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	connect := func(ctx context.Context, conf *pgx.ConnConfig) *pgx.Conn {
		c, err := pgx.ConnectConfig(ctx, conf)
		require.NoError(t, err)
		return c
	}
	writer := connect(ctx, adminConfig)
	defer func() { require.NoError(t, writer.Close(ctx)) }()
	exec := func(sql string) { _, err := writer.Exec(ctx, sql); require.NoError(t, err) }
	exec(`CREATE SCHEMA handoff;
 CREATE TABLE handoff.items (id integer primary key, price integer);
 ALTER TABLE handoff.items REPLICA IDENTITY FULL;
 INSERT INTO handoff.items SELECT i,i FROM generate_series(1,1100) i;
 CREATE PUBLICATION handoff_feed FOR TABLE handoff.items;
 CREATE ROLE handoff_reader LOGIN REPLICATION PASSWORD '` + readerConfig.Password + `';
 GRANT USAGE ON SCHEMA handoff TO handoff_reader;
 GRANT SELECT ON handoff.items TO handoff_reader`)

	slot := fmt.Sprintf("handoff_%d", writer.PgConn().PID())
	var relation pgoutput.Relation
	var point string
	const inactive = "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1"
	var created bool
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		admin := connect(cleanup, adminConfig)
		defer func() { require.NoError(t, admin.Close(cleanup)) }()
		defer func() {
			_, err := admin.Exec(cleanup, "DROP PUBLICATION handoff_feed; DROP SCHEMA handoff CASCADE; DROP ROLE handoff_reader")
			require.NoError(t, err)
		}()
		if created {
			waitForSlot(t, cleanup, admin, inactive, slot)
			_, err := admin.Exec(cleanup, "SELECT pg_drop_replication_slot($1)", slot)
			require.NoError(t, err)
		}
	}()

	func() {
		exporter := connect(ctx, streamConfig)
		defer func() { require.NoError(t, exporter.Close(ctx)) }()
		require.Error(t, pgoutput.CheckCaptureAccess(ctx, writer, "handoff", "items"))
		require.NoError(t, pgoutput.CheckCaptureAccess(ctx, exporter, "handoff", "items"))
		require.Error(t, pgoutput.LockReader(ctx, writer, slot))
		require.NoError(t, pgoutput.LockReader(ctx, exporter, slot))
		require.Error(t, pgoutput.LockReader(ctx, exporter, slot))
		var name, snapshot, plugin string
		err := exporter.QueryRow(ctx, "CREATE_REPLICATION_SLOT "+slot+" LOGICAL pgoutput (SNAPSHOT 'export')").Scan(&name, &point, &snapshot, &plugin)
		require.NoError(t, err)
		created = true
		require.Equal(t, slot, name)
		require.Equal(t, "pgoutput", plugin)
		reader := connect(ctx, readerConfig)
		defer func() { require.NoError(t, reader.Close(ctx)) }()
		tx, err := reader.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback(ctx)) }()
		quoted, err := reader.PgConn().EscapeString(snapshot)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "SET TRANSACTION SNAPSHOT '"+quoted+"'")
		require.NoError(t, err)
		relation, err = pgoutput.InspectRelation(ctx, tx, "handoff_feed", "handoff", "items")
		require.NoError(t, err)
		exec("BEGIN; INSERT INTO handoff.items VALUES (1101,1); UPDATE handoff.items SET price=2 WHERE id=1101; DELETE FROM handoff.items WHERE id=1; COMMIT")
		exec("INSERT INTO handoff.items VALUES (1102,3)")
		rows, err := relation.Snapshot.Copy(ctx, tx)
		require.NoError(t, err)
		require.Len(t, rows, 1100)
		require.Equal(t, "1", string(rows[0][0]))
		require.Equal(t, "1100", string(rows[1099][0]))
	}()
	var hi, lo uint32
	_, err = fmt.Sscanf(point, "%X/%X", &hi, &lo)
	require.NoError(t, err)
	start := uint64(hi)<<32 | uint64(lo)
	waitForSlot(t, ctx, writer, inactive, slot)
	first := connect(ctx, streamConfig)
	defer func() { require.NoError(t, first.Close(ctx)) }()
	exec("REVOKE SELECT ON handoff.items FROM handoff_reader")
	require.Error(t, pgoutput.CheckCaptureAccess(ctx, first, "handoff", "items"))
	exec("GRANT SELECT ON handoff.items TO handoff_reader; REVOKE USAGE ON SCHEMA handoff FROM handoff_reader")
	require.Error(t, pgoutput.CheckCaptureAccess(ctx, first, "handoff", "items"))
	exec("GRANT USAGE ON SCHEMA handoff TO handoff_reader; ALTER ROLE handoff_reader NOREPLICATION")
	require.Error(t, pgoutput.CheckCaptureAccess(ctx, first, "handoff", "items"))
	exec("ALTER ROLE handoff_reader REPLICATION")
	require.NoError(t, pgoutput.CheckCaptureAccess(ctx, first, "handoff", "items"))
	baseline, err := pgoutput.InspectSlot(ctx, first, slot)
	require.NoError(t, err)
	require.Equal(t, start, baseline.Confirmed)
	enrolled, err := relation.Identity(baseline.Primary)
	require.NoError(t, err)

	checkContender := func() {
		t.Helper()
		other := connect(ctx, streamConfig)
		defer func() { require.NoError(t, other.Close(ctx)) }()
		require.Error(t, pgoutput.LockReader(ctx, other, slot))
	}
	// Even an inactive slot can have a reader between inspection and
	// START_REPLICATION. Losing its socket must release the reservation.
	func() {
		owner := connect(ctx, streamConfig)
		// The test deliberately breaks the transport before pgx cleanup.
		defer func() { _ = owner.Close(ctx) }()
		require.NoError(t, pgoutput.LockReader(ctx, owner, slot))
		checkContender()
		require.NoError(t, owner.PgConn().Conn().Close())
		waitForSlot(t, ctx, writer, "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1)", owner.PgConn().PID())
	}()

	read := func(saved uint64, count int, feedback bool) pgoutput.Commit {
		c := connect(ctx, streamConfig)
		defer func() { require.NoError(t, c.Close(ctx)) }()
		waitForSlot(t, ctx, writer, inactive, slot)
		require.NoError(t, pgoutput.LockReader(ctx, c, slot))
		guard := connect(ctx, readerConfig)
		defer func() { require.NoError(t, guard.Close(ctx)) }()
		tx, err := guard.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback(ctx)) }()
		current, err := pgoutput.InspectRelation(ctx, tx, "handoff_feed", "handoff", "items")
		require.NoError(t, err)
		require.NoError(t, current.Check(relation))
		require.NoError(t, pgoutput.CheckCaptureAccess(ctx, c, "handoff", "items"))
		state, err := pgoutput.InspectSlot(ctx, c, slot)
		require.NoError(t, err)
		identity, err := current.Identity(state.Primary)
		require.NoError(t, err)
		require.Equal(t, enrolled, identity)
		require.NoError(t, state.Resume(baseline.Primary, saved))
		require.Equal(t, start, state.Confirmed)
		pc := c.PgConn()
		f := pc.Frontend()
		f.SendQuery(&pgproto3.Query{String: fmt.Sprintf("START_REPLICATION SLOT %s LOGICAL %X/%X (proto_version '1', publication_names 'handoff_feed')", slot, saved>>32, saved&0xffffffff)})
		require.NoError(t, f.Flush())
		// The two commits fit in 260 wire bytes. Their five decoded row
		// images need 262 bytes. Read ahead and reconnect at the first end.
		window := pgoutput.Window{After: saved, Through: state.Flushed, Rows: 4, Bytes: 260, Relation: relation.Message}
		if feedback {
			window.Bytes = 8 << 20
		}
		commitsRead := 0
		batch, err := window.ReadStream(ctx, current, func(ctx context.Context) ([]byte, error) {
			for {
				m, err := pc.ReceiveMessage(ctx)
				if err != nil {
					return nil, err
				}
				switch msg := m.(type) {
				case *pgproto3.CopyBothResponse:
					checkContender()
					if feedback {
						status := make([]byte, 34)
						status[0] = 'r'
						for _, off := range []int{1, 9, 17} {
							binary.BigEndian.PutUint64(status[off:], saved)
						}
						// PostgreSQL counts microseconds since 2000-01-01 UTC.
						micros := time.Now().UnixMicro() - 946684800000000
						_, err := binary.Encode(status[25:33], binary.BigEndian, micros)
						require.NoError(t, err)
						f.Send(&pgproto3.CopyData{Data: status})
						require.NoError(t, f.Flush())
					}
				case *pgproto3.CopyData:
					if len(msg.Data) > 25 && msg.Data[0] == 'w' && msg.Data[25] == 'C' {
						commitsRead++
					}
					return msg.Data, nil
				}
			}
		})
		require.NoError(t, err)
		if !feedback {
			require.Equal(t, 2, commitsRead)
		}
		require.Len(t, batch, 1)
		require.Len(t, batch[0].Changes, count)
		if feedback {
			waitForSlot(t, ctx, writer, "SELECT confirmed_flush_lsn = $2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", slot, fmt.Sprintf("%X/%X", saved>>32, saved&0xffffffff))
		}
		return batch[0]
	}
	original := read(start, 3, false)
	require.Equal(t, original, read(start, 3, false))
	insert, update, deleted := original.Changes[0], original.Changes[1], original.Changes[2]
	require.Nil(t, insert.Before)
	require.Equal(t, "1101", *insert.After[0])
	require.Equal(t, "1", *insert.After[1])
	require.Equal(t, insert.After, update.Before)
	require.Equal(t, "1101", *update.After[0])
	require.Equal(t, "2", *update.After[1])
	require.Equal(t, "1", *deleted.Before[0])
	require.Nil(t, deleted.After)
	// Leave unrelated WAL after the last commit and room in both budgets.
	exec("SELECT pg_logical_emit_message(false, 'probe', 'synthetic', true)")
	later := read(original.End, 1, true)
	require.Equal(t, "1102", *later.Changes[0].After[0])
	require.Greater(t, later.End, original.End)
}

// Keep polling synchronous so cleanup never races a query on the same connection.
func waitForSlot(t *testing.T, ctx context.Context, c *pgx.Conn, query string, args ...any) {
	t.Helper()
	poll, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for {
		var ok bool
		require.NoError(t, c.QueryRow(poll, query, args...).Scan(&ok))
		if ok {
			return
		}
		select {
		case <-poll.Done():
			t.Fatal(poll.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}
