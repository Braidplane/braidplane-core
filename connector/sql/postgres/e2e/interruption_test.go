package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// Revoke permission at each successive authority check until a whole attempt
// succeeds. This includes checks after I/O without fixing their number or order.
func retryWithRevocation(t *testing.T, parent context.Context, attempt func(context.Context) error) {
	t.Helper()
	denied := xerror.New(xerror.KindForbidden, "TEST_CAPTURE_REVOKED", "capture permission revoked")
	for stop := 1; ; stop++ {
		checks := 0
		ctx := providercall.WithCheck(parent, func(context.Context) error {
			checks++
			if checks >= stop {
				return denied
			}
			return nil
		})
		err := attempt(ctx)
		if checks < stop {
			require.NoError(t, err)
			require.Positive(t, checks)
			return
		}
		require.ErrorIs(t, err, denied, "revocation at check %d", stop)
	}
}

func checkInterruptedCapture(t *testing.T, admin *pgx.Conn, cfg *pgx.ConnConfig, setup pgoutput.Setup) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	setup.Slot += "_retry"
	connect := func() *pgx.Conn {
		t.Helper()
		c, err := pgx.ConnectConfig(ctx, cfg)
		require.NoError(t, err)
		return c
	}
	// The caller must inspect and explicitly remove any persistent slot left
	// behind after export. Only this fixture owns the retry slot.
	cleanupSlot := func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer stop()
		waitForSlot(t, cleanup, admin, "SELECT NOT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name=$1 AND active)", setup.Slot)
		_, err := admin.Exec(cleanup, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1", setup.Slot)
		require.NoError(t, err)
	}
	defer cleanupSlot()
	var expected pgoutput.SourceIdentity
	retryWithRevocation(t, ctx, func(auth context.Context) error {
		c := connect()
		defer func() { require.NoError(t, c.Close(ctx)) }()
		id, err := setup.Preview(auth, c)
		if err != nil {
			require.Zero(t, id)
		} else {
			expected = id
		}
		return err
	})
	var initial pgoutput.Baseline
	retryWithRevocation(t, ctx, func(auth context.Context) error {
		exporter, reader := connect(), connect()
		base, err := setup.Create(auth, exporter, reader, func(_ context.Context, id pgoutput.SourceIdentity) error {
			require.Equal(t, expected, id)
			return nil
		})
		require.True(t, exporter.IsClosed())
		require.True(t, reader.IsClosed())
		if err != nil {
			require.Zero(t, base)
			cleanupSlot()
		} else {
			require.Equal(t, expected, base.Source)
			require.Len(t, base.Rows, 1100)
			initial = base
		}
		return err
	})
	poll := pgoutput.Poll{Enrolled: expected, Relation: initial.Relation, Rows: 1, Bytes: 8192}
	read := func(auth context.Context, saved uint64) (pgoutput.Batch, error) {
		t.Helper()
		waitForSlot(t, ctx, admin, "SELECT NOT active FROM pg_replication_slots WHERE slot_name=$1", setup.Slot)
		guard, stream := connect(), connect()
		batch, err := poll.Read(auth, guard, stream, func(_ context.Context, state pgoutput.SlotState) (uint64, error) {
			require.Equal(t, initial.End, state.Confirmed)
			return saved, nil
		})
		require.True(t, guard.IsClosed())
		require.True(t, stream.IsClosed())
		if err != nil {
			require.Zero(t, batch)
		}
		return batch, err
	}
	allowed := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	checkCode := func(err error, code string) {
		t.Helper()
		var failure *xerror.Error
		require.ErrorAs(t, err, &failure)
		require.Equal(t, code, failure.Code())
	}
	preview := connect()
	id, err := setup.Preview(allowed, preview)
	require.NoError(t, preview.Close(ctx))
	checkCode(err, "PGOUTPUT_SNAPSHOT")
	require.Zero(t, id)

	for _, invalid := range []uint64{initial.End - 1, ^uint64(0)} {
		_, err := read(allowed, invalid)
		checkCode(err, "PGOUTPUT_CONTINUITY")
	}
	idle, err := read(allowed, initial.End)
	require.NoError(t, err)
	require.Zero(t, idle)
	_, err = admin.Exec(ctx, "INSERT INTO handoff.items VALUES (0,42)")
	require.NoError(t, err)
	defer func() {
		_, err := admin.Exec(ctx, "DELETE FROM handoff.items WHERE id=0")
		require.NoError(t, err)
	}()
	retryWithRevocation(t, ctx, func(auth context.Context) error {
		batch, err := read(auth, initial.End)
		if err != nil {
			return err
		}
		require.Len(t, batch.Commits, 1)
		require.Greater(t, batch.End, initial.End)
		require.Equal(t, batch.Commits[0].End, batch.End)
		require.Len(t, batch.Commits[0].Changes, 1)
		change := batch.Commits[0].Changes[0]
		require.Nil(t, change.Before)
		require.Equal(t, "0", *change.After[0])
		require.Equal(t, "42", *change.After[1])
		return nil
	})
	waitForSlot(t, ctx, admin, "SELECT NOT active AND confirmed_flush_lsn=$2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", setup.Slot, fmt.Sprintf("%X/%X", initial.End>>32, initial.End&0xffffffff))

	// A changed wire descriptor must stop the read before claiming progress.
	_, err = admin.Exec(ctx, "ALTER TABLE handoff.items ADD COLUMN extra text")
	require.NoError(t, err)
	defer func() {
		_, err := admin.Exec(ctx, "ALTER TABLE handoff.items DROP COLUMN extra")
		require.NoError(t, err)
	}()
	unexpected := func(context.Context, pgoutput.SlotState) (uint64, error) {
		t.Fatal("claimed progress for an invalid source")
		return 0, nil
	}
	batch, err := poll.Read(allowed, connect(), connect(), unexpected)
	checkCode(err, "PGOUTPUT_RELATION")
	require.Zero(t, batch)
	cleanupSlot()
	batch, err = poll.Read(allowed, connect(), connect(), unexpected)
	checkCode(err, "PGOUTPUT_SLOT")
	require.Zero(t, batch)
}
