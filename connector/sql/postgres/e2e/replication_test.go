package postgres_test

import (
	"context"
	"encoding/binary"
	"encoding/hex"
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
	connect := func(ctx context.Context, replication bool) *pgx.Conn {
		conf, err := pgx.ParseConfig(fmt.Sprintf("host=localhost port=%d dbname=%s user=%s password=%s sslmode=disable connect_timeout=5", cfg.Port, cfg.Database, cfg.User, cfg.Password))
		require.NoError(t, err)
		conf.MaxProtocolMessageBodyLen = 8 << 20
		if replication {
			conf.RuntimeParams["replication"] = "database"
			conf.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
		}
		c, err := pgx.ConnectConfig(ctx, conf)
		require.NoError(t, err)
		return c
	}
	writer := connect(ctx, false)
	defer func() { require.NoError(t, writer.Close(ctx)) }()
	exec := func(sql string) { _, err := writer.Exec(ctx, sql); require.NoError(t, err) }
	exec(`CREATE SCHEMA handoff;
 CREATE TABLE handoff.items (id integer primary key, price integer);
 ALTER TABLE handoff.items REPLICA IDENTITY FULL;
 INSERT INTO handoff.items SELECT i,i FROM generate_series(1,1100) i;
 CREATE PUBLICATION handoff_feed FOR TABLE handoff.items`)

	slot := fmt.Sprintf("handoff_%d", writer.PgConn().PID())
	var relation []byte
	var point string
	const inactive = "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1"
	var created bool
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		admin := connect(cleanup, false)
		defer func() { require.NoError(t, admin.Close(cleanup)) }()
		defer func() {
			_, err := admin.Exec(cleanup, "DROP PUBLICATION handoff_feed; DROP SCHEMA handoff CASCADE")
			require.NoError(t, err)
		}()
		if created {
			waitForSlot(t, cleanup, admin, inactive, slot)
			_, err := admin.Exec(cleanup, "SELECT pg_drop_replication_slot($1)", slot)
			require.NoError(t, err)
		}
	}()

	func() {
		exporter := connect(ctx, true)
		defer func() { require.NoError(t, exporter.Close(ctx)) }()
		var name, snapshot, plugin string
		err := exporter.QueryRow(ctx, "CREATE_REPLICATION_SLOT "+slot+" LOGICAL pgoutput (SNAPSHOT 'export')").Scan(&name, &point, &snapshot, &plugin)
		require.NoError(t, err)
		created = true
		require.Equal(t, slot, name)
		require.Equal(t, "pgoutput", plugin)
		reader := connect(ctx, false)
		defer func() { require.NoError(t, reader.Close(ctx)) }()
		tx, err := reader.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback(ctx)) }()
		quoted, err := reader.PgConn().EscapeString(snapshot)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "SET TRANSACTION SNAPSHOT '"+quoted+"'")
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "LOCK TABLE ONLY handoff.items IN ACCESS SHARE MODE")
		require.NoError(t, err)
		pub, err := pgoutput.InspectPublication(ctx, tx, "handoff_feed", "handoff", "items")
		require.NoError(t, err)
		// pgoutput v1 Relation for the exact two int4 columns above.
		relation, err = hex.DecodeString(fmt.Sprintf("52%08x68616e646f6666006974656d73006600020169640000000017ffffffff0170726963650000000017ffffffff", pub.TableOID))
		require.NoError(t, err)
		exec("BEGIN; INSERT INTO handoff.items VALUES (1101,1); UPDATE handoff.items SET price=2 WHERE id=1101; DELETE FROM handoff.items WHERE id=1; COMMIT")
		exec("INSERT INTO handoff.items VALUES (1102,3)")
		rows, err := (pgoutput.SnapshotTable{Schema: "handoff", Table: "items", Key: []string{"id"}}).Copy(ctx, tx)
		require.NoError(t, err)
		require.Len(t, rows, 1100)
		require.Equal(t, "1", string(rows[0][0]))
		require.Equal(t, "1100", string(rows[1099][0]))
	}()
	var hi, lo uint32
	_, err := fmt.Sscanf(point, "%X/%X", &hi, &lo)
	require.NoError(t, err)
	start := uint64(hi)<<32 | uint64(lo)
	waitForSlot(t, ctx, writer, inactive, slot)
	first := connect(ctx, true)
	baseline, err := pgoutput.InspectSlot(ctx, first, slot)
	require.NoError(t, first.Close(ctx))
	require.NoError(t, err)
	require.Equal(t, start, baseline.Confirmed)

	read := func(saved uint64, count int, feedback bool) pgoutput.Transaction {
		c := connect(ctx, true)
		defer func() { require.NoError(t, c.Close(ctx)) }()
		waitForSlot(t, ctx, writer, inactive, slot)
		state, err := pgoutput.InspectSlot(ctx, c, slot)
		require.NoError(t, err)
		require.NoError(t, state.Resume(baseline.Primary, saved))
		require.Equal(t, start, state.Confirmed)
		pc := c.PgConn()
		f := pc.Frontend()
		f.SendQuery(&pgproto3.Query{String: fmt.Sprintf("START_REPLICATION SLOT %s LOGICAL %X/%X (proto_version '1', publication_names 'handoff_feed')", slot, saved>>32, saved&0xffffffff)})
		require.NoError(t, f.Flush())
		window := pgoutput.Window{After: saved, Through: state.Flushed, Rows: count, Bytes: 8 << 20, Relation: relation}
		batch, err := window.Read(ctx, func(ctx context.Context) ([]byte, error) {
			for {
				m, err := pc.ReceiveMessage(ctx)
				if err != nil {
					return nil, err
				}
				switch msg := m.(type) {
				case *pgproto3.CopyBothResponse:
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
					require.NotEmpty(t, msg.Data)
					if msg.Data[0] == 'w' {
						require.Greater(t, len(msg.Data), 25)
						return msg.Data[25:], nil
					}
					require.Equal(t, byte('k'), msg.Data[0])
				}
			}
		})
		require.NoError(t, err)
		require.Len(t, batch, 1)
		require.Len(t, batch[0].Changes, count)
		if feedback {
			waitForSlot(t, ctx, writer, "SELECT confirmed_flush_lsn = $2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", slot, fmt.Sprintf("%X/%X", saved>>32, saved&0xffffffff))
		}
		return batch[0]
	}
	original := read(start, 3, false)
	require.Equal(t, original, read(start, 3, false))
	layout := pgoutput.Layout{TableOID: binary.BigEndian.Uint32(relation[1:]), Columns: 2, Key: []int{0}}
	for i, op := range []byte("IUD") {
		msg := original.Changes[i]
		require.Equal(t, op, msg[0])
		change, err := layout.Decode(msg)
		require.NoError(t, err)
		if op == 'D' {
			require.Equal(t, "1", *change.Before[0])
		} else {
			require.Equal(t, "1101", *change.After[0])
			require.Equal(t, fmt.Sprint(i+1), *change.After[1])
		}
	}
	later := read(original.End, 1, true)
	change, err := layout.Decode(later.Changes[0])
	require.NoError(t, err)
	require.Equal(t, "1102", *change.After[0])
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
