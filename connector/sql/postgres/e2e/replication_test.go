package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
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

	slot := fmt.Sprintf("handoff_%d_%x", writer.PgConn().PID(), rand.Text()[:8])
	const inactive = "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1"
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stop()
		admin := connect(cleanup, adminConfig)
		defer func() { require.NoError(t, admin.Close(cleanup)) }()
		defer func() {
			_, err := admin.Exec(cleanup, "DROP PUBLICATION handoff_feed; DROP SCHEMA handoff CASCADE; DROP ROLE handoff_reader")
			require.NoError(t, err)
		}()
		var created bool
		require.NoError(t, admin.QueryRow(cleanup, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", slot).Scan(&created))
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
	}()
	setup := pgoutput.Setup{Slot: slot, Publication: "handoff_feed", Schema: "handoff", Table: "items"}
	t.Run("interrupted enrollment and resume", func(t *testing.T) {
		checkInterruptedCapture(t, writer, streamConfig, setup)
	})
	setupCtx := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	refused, err := setup.Create(setupCtx, connect(ctx, streamConfig), connect(ctx, streamConfig), func(context.Context, pgoutput.SourceIdentity) error { return context.Canceled })
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, refused)
	revoked := false
	live := providercall.WithCheck(ctx, func(context.Context) error {
		if revoked {
			return context.Canceled
		}
		return nil
	})
	refused, err = setup.Create(live, connect(ctx, streamConfig), connect(ctx, streamConfig), func(context.Context, pgoutput.SourceIdentity) error {
		revoked = true
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, refused)
	require.NoError(t, live.Err())
	trace := &snapshotTrace{onPage: func() {
		exec("BEGIN; INSERT INTO handoff.items VALUES (1101,1); UPDATE handoff.items SET price=2 WHERE id=1101; DELETE FROM handoff.items WHERE id=1; COMMIT")
		exec("INSERT INTO handoff.items VALUES (1102,3)")
	}}
	copyConfig := streamConfig.Copy()
	copyConfig.Tracer = trace
	var approved pgoutput.SourceIdentity
	initial, err := setup.Create(setupCtx, connect(ctx, streamConfig), connect(ctx, copyConfig), func(_ context.Context, id pgoutput.SourceIdentity) error {
		approved = id
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, trace.pages)
	require.Equal(t, approved, initial.Source)
	relation, baselineRows, start := initial.Relation, initial.Rows, initial.End
	require.Len(t, baselineRows, 1100)
	require.Equal(t, "1", string(baselineRows[0][0]))
	require.Equal(t, "1100", string(baselineRows[1099][0]))
	var storedSnapshot pgoutput.Capture
	require.NoError(t, json.Unmarshal(initial.Data, &storedSnapshot))
	require.Equal(t, baselineRows, storedSnapshot.Snapshot)
	require.Equal(t, start, storedSnapshot.End)
	require.Equal(t, approved.Digest, storedSnapshot.Source)
	waitForSlot(t, ctx, writer, inactive, slot)
	// A second setup must leave the existing slot and position intact.
	duplicate, err := setup.Create(setupCtx, connect(ctx, streamConfig), connect(ctx, streamConfig), func(context.Context, pgoutput.SourceIdentity) error { return nil })
	require.Error(t, err)
	require.Zero(t, duplicate)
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

	poll := pgoutput.Poll{Enrolled: enrolled, Relation: relation, Rows: 4, Bytes: 260}
	unexpected := func(context.Context, pgoutput.SlotState) (uint64, error) {
		t.Fatal("unexpected checkpoint access")
		return 0, nil
	}
	denied := connect(ctx, streamConfig)
	_, err = poll.Read(ctx, connect(ctx, streamConfig), denied, unexpected)
	require.Error(t, err)
	require.True(t, denied.IsClosed())

	read := func(saved uint64, budget int, denyFeedback bool) []pgoutput.Commit {
		waitForSlot(t, ctx, writer, inactive, slot)
		guard := connect(ctx, streamConfig)
		c := connect(ctx, streamConfig)
		defer func() { _ = c.Close(ctx) }()
		checked := false
		authorized := providercall.WithCheck(ctx, func(ctx context.Context) error {
			var active bool
			require.NoError(t, writer.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active))
			if active {
				checked = true
				checkContender()
				if denyFeedback {
					return context.Canceled
				}
			}
			return nil
		})
		poll := pgoutput.Poll{Enrolled: enrolled, Relation: relation, Rows: 4, Bytes: budget}
		batch, err := poll.Read(authorized, guard, c, func(ctx context.Context, state pgoutput.SlotState) (uint64, error) {
			require.NoError(t, state.Resume(baseline.Primary, saved))
			require.Equal(t, start, state.Confirmed)
			return saved, nil
		})
		require.True(t, c.IsClosed())
		require.True(t, guard.IsClosed())
		require.True(t, checked)
		if denyFeedback {
			require.ErrorIs(t, err, context.Canceled)
			require.Empty(t, batch)
			return nil
		}
		require.NoError(t, err)
		require.Len(t, batch.Commits, 1)
		require.Equal(t, batch.Commits[0].End, batch.End)
		var encoded pgoutput.Capture
		require.NoError(t, json.Unmarshal(batch.Data, &encoded))
		require.Equal(t, enrolled.Digest, encoded.Source)
		require.Equal(t, saved, encoded.After)
		require.Equal(t, batch.End, encoded.End)
		require.Len(t, encoded.Transactions, 1)
		require.Len(t, encoded.Transactions[0].Changes, len(batch.Commits[0].Changes))
		return batch.Commits
	}
	// The two commits fit in 260 wire bytes. Their five decoded row
	// images need 262 bytes. Read ahead and reconnect at the first end.
	original := read(start, 260, false)[0]
	require.Len(t, original.Changes, 3)
	replay := read(start, 260, false)[0]
	require.Equal(t, original, replay)
	insert, update, deleted := original.Changes[0], original.Changes[1], original.Changes[2]
	require.Nil(t, insert.Before)
	require.Equal(t, "1101", *insert.After[0])
	require.Equal(t, "1", *insert.After[1])
	require.Equal(t, insert.After, update.Before)
	require.Equal(t, "1101", *update.After[0])
	require.Equal(t, "2", *update.After[1])
	require.Equal(t, "1", *deleted.Before[0])
	require.Nil(t, deleted.After)
	checkDestination(t, ctx, relation, start, baselineRows, original, replay)
	// The runtime supplies enrollment and progress separately. Neither
	// the credentials nor the encoded checkpoint belongs in the result.
	waitForSlot(t, ctx, writer, inactive, slot)
	source := postgres.CaptureSource{SystemID: enrolled.SystemID, Digest: enrolled.Digest, Slot: slot, Schema: "handoff", Table: "items", Publication: "handoff_feed"}
	cfg.Host, cfg.User, cfg.Password = "127.0.0.1", readerConfig.User, readerConfig.Password
	authorized := providercall.WithCheck(transportsecurity.WithPlaintext(ctx), func(context.Context) error { return nil })
	checkCaptureSetup(t, setupCtx, writer, cfg, source)
	wrong := source
	wrong.Digest[0] ^= 1
	_, err = postgres.ReadCapture(authorized, cfg, wrong, types.ExecutionLimits{}, func(context.Context) (uint64, error) {
		t.Fatal("wrong enrollment reached the claim")
		return 0, nil
	})
	require.Error(t, err)
	claimed := false
	captured, err := postgres.ReadCapture(authorized, cfg, source, types.ExecutionLimits{MaxResultRows: 3}, func(context.Context) (uint64, error) {
		checkContender()
		claimed = true
		return start, nil
	})
	require.NoError(t, err)
	require.True(t, claimed)
	require.Equal(t, original.End, captured.End)
	require.Equal(t, 3, captured.Result.RowCount)
	require.Equal(t, "delete", captured.Result.Rows[2]["operation"])
	var stored pgoutput.Capture
	require.NoError(t, json.Unmarshal(captured.Data, &stored))
	require.Equal(t, source.Digest, stored.Source)
	require.Equal(t, original.End, stored.End)
	visible, err := json.Marshal(captured)
	require.NoError(t, err)
	require.NotContains(t, string(visible), cfg.Password)
	require.NotContains(t, string(visible), `"Data"`)
	require.NotContains(t, string(visible), `"End"`)
	// Leave unrelated WAL after the last commit and room in both budgets.
	exec("SELECT pg_logical_emit_message(false, 'probe', 'synthetic', true)")
	// Revoke authority after START_REPLICATION. The next read must
	// still see the initial confirmed position.
	read(original.End, 8<<20, true)
	later := read(original.End, 8<<20, false)[0]
	require.Len(t, later.Changes, 1)
	waitForSlot(t, ctx, writer, "SELECT confirmed_flush_lsn = $2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", slot, fmt.Sprintf("%X/%X", original.End>>32, original.End&0xffffffff))
	require.Equal(t, "1102", *later.Changes[0].After[0])
	require.Greater(t, later.End, original.End)

	// Change the publication while streaming. The final inspection must
	// see a fresh catalog snapshot and discard the whole result.
	waitForSlot(t, ctx, writer, inactive, slot)
	guard := connect(ctx, streamConfig)
	stream := connect(ctx, streamConfig)
	drifted := false
	alter := providercall.WithCheck(ctx, func(context.Context) error {
		var active bool
		require.NoError(t, writer.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slot).Scan(&active))
		if active && !drifted {
			checkContender()
			exec("ALTER PUBLICATION handoff_feed SET (publish='insert, update, truncate')")
			drifted = true
		}
		return nil
	})
	dropped, err := poll.Read(alter, guard, stream, func(context.Context, pgoutput.SlotState) (uint64, error) { return original.End, nil })
	require.True(t, drifted)
	require.Zero(t, dropped)
	var invalid *xerror.Error
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, "PGOUTPUT_PUBLICATION", invalid.Code())
	require.True(t, guard.IsClosed())
	waitForSlot(t, ctx, writer, inactive, slot)
	changed := connect(ctx, streamConfig)
	_, err = poll.Read(providercall.WithCheck(ctx, func(context.Context) error { return nil }), connect(ctx, streamConfig), changed, unexpected)
	invalid = nil
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, "PGOUTPUT_PUBLICATION", invalid.Code())
	require.True(t, changed.IsClosed())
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

// Exercise the adapter with the same restricted login on a separate slot.
func checkCaptureSetup(t *testing.T, ctx context.Context, admin *pgx.Conn, cfg postgres.Config, source postgres.CaptureSource) {
	t.Helper()
	setup := postgres.CaptureSetup{Schema: source.Schema, Table: source.Table, Publication: source.Publication, Slot: source.Slot + "_setup"}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		var exists bool
		require.NoError(t, admin.QueryRow(cleanup, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", setup.Slot).Scan(&exists))
		if exists {
			waitForSlot(t, cleanup, admin, "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1", setup.Slot)
			_, err := admin.Exec(cleanup, "SELECT pg_drop_replication_slot($1)", setup.Slot)
			require.NoError(t, err)
		}
	}()
	manager, err := connector.NewManager(connector.NewConnectorWithTracing(connector.NewConnectorWithTransportPolicy(connector.NewConnector, true)), connector.RuntimePoolSettings{})
	require.NoError(t, err)
	defer func() { require.NoError(t, manager.Close()) }()
	id := connector.RuntimeIdentity{OrganizationSlug: "tenant", DataSourceSlug: "source", DataSourceType: model.DataSourceTypePostgres, ConfigVersion: "1", CredentialVersion: "1"}
	credentials, err := json.Marshal(map[string]string{"username": cfg.User, "password": cfg.Password})
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{
		"host": cfg.Host, "port": cfg.Port, "database": cfg.Database,
		"allow_private_hosts": true, "ssl_mode": "disable",
	})
	require.NoError(t, err)
	preview, err := manager.PreviewPostgresCapture(ctx, id, config, credentials, setup, types.ExecutionLimits{})
	require.NoError(t, err)
	require.NotZero(t, preview.Digest)
	var exists bool
	require.NoError(t, admin.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)", setup.Slot).Scan(&exists))
	require.False(t, exists)
	denied, err := manager.StartPostgresCapture(ctx, id, config, credentials, setup, types.ExecutionLimits{}, func(context.Context, postgres.CaptureSource) error { return context.Canceled })
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, denied)
	var enrolled postgres.CaptureSource
	initial, err := manager.StartPostgresCapture(ctx, id, config, credentials, setup, types.ExecutionLimits{}, func(_ context.Context, id postgres.CaptureSource) error {
		enrolled = id
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, preview, enrolled)
	occupied, err := manager.PreviewPostgresCapture(ctx, id, config, credentials, setup, types.ExecutionLimits{})
	require.Error(t, err)
	require.Zero(t, occupied)
	require.Equal(t, source.SystemID, enrolled.SystemID)
	require.Equal(t, setup.Slot, enrolled.Slot)
	require.NotZero(t, enrolled.Digest)
	require.NotEmpty(t, initial.Data)
	require.NotZero(t, initial.End)
	require.Equal(t, 1101, initial.Result.RowCount)
	require.Equal(t, "snapshot", initial.Result.Rows[0]["operation"])
	waitForSlot(t, ctx, admin, "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1", setup.Slot)
	idle, err := manager.ReadPostgresCapture(ctx, id, config, credentials, enrolled, types.ExecutionLimits{}, func(context.Context) (uint64, error) { return initial.End, nil })
	require.NoError(t, err)
	require.Zero(t, idle.Result.RowCount)
	require.Zero(t, idle.End)
	require.Zero(t, manager.Snapshot().Entries)
}
