package e2e

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestReserveSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "snapshot reservation")
	txm := postgres.NewTransactionManager(pool)
	store, owner, _, _ := seedReader(t, pool, txm)
	owner.SlotName = "new_orders"
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	_, _, err := store.ReserveSnapshot(t.Context(), owner)
	require.Error(t, err)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		_, _, err := store.ReserveSnapshot(ctx, owner)
		require.Error(t, err)
		return nil
	}))
	reader, generation, err := store.ReserveSnapshot(ctx, owner)
	require.NoError(t, err)
	require.NotZero(t, generation)
	require.Zero(t, reader.End())
	_, _, err = store.ReserveSnapshot(ctx, owner)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	_, err = store.Resume(ctx, owner, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)

	snapshot := capture.Batch{End: 30, Data: []byte("complete snapshot")}
	require.Error(t, reader.Complete(ctx, snapshot))
	require.ErrorIs(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		require.NoError(t, reader.Complete(ctx, snapshot))
		return context.Canceled
	}), context.Canceled)
	_, err = store.Resume(ctx, owner, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return reader.Complete(ctx, snapshot)
	}))
	next, err := store.Resume(ctx, owner, generation)
	require.NoError(t, err)
	require.Equal(t, snapshot.End, next.End())
	require.NoError(t, next.Discard(ctx))

	// A failed copy can neither resume from zero nor transfer the slot.
	owner.SlotName = "interrupted"
	abandoned, id, err := store.ReserveSnapshot(ctx, owner)
	require.NoError(t, err)
	require.NoError(t, abandoned.Discard(ctx))
	_, err = store.Resume(ctx, owner, id)
	require.Error(t, err)
	_, _, err = store.ReserveSnapshot(ctx, owner)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)

	owner.SlotName = "revoked"
	checks := 0
	revoked := providercall.WithCheck(t.Context(), func(context.Context) error {
		checks++
		if checks > 1 {
			return context.Canceled
		}
		return nil
	})
	_, id, err = store.ReserveSnapshot(revoked, owner)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, id)
	var idle bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT claim_token IS NULL FROM postgres_capture_owners WHERE organization_id=$1 AND slot_name=$2", owner.OrganizationID, owner.SlotName).Scan(&idle))
	require.True(t, idle)
}
