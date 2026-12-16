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

func TestRecreatedBindingRequiresNewReview(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "replace binding before reservation")
	store, owner, _, f := seedReader(t, pool, postgres.NewTransactionManager(pool))
	run := boundRun(t, pool, owner)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	review := func() capture.Assignment {
		resolved, err := postgrescapture.SetupOwner(ctx, pool, run, owner.SystemID, "new_orders", owner.Digest)
		require.NoError(t, err)
		return capture.Assignment{Owner: resolved, Run: run}
	}
	first := review()
	_, err := pool.Exec(ctx, "DELETE FROM data_source_bindings WHERE id=$1", f.Binding)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO data_source_bindings
 (project_environment_id, data_source_ref_id, data_source_id, project_id, organization_id, pipeline_spec_id)
 VALUES ($1,$2,$3,$4,$5,$6)`, f.Enabled, f.Refs[0], f.Source[0], f.Projects[0], f.Org[0], f.Specs[0])
	require.NoError(t, err)
	second := review()
	require.NotEqual(t, first.SetupReviewDigest(), second.SetupReviewDigest())
	require.ErrorIs(t, postgrescapture.VerifySetupBinding(ctx, pool, first.Owner, run), postgrescapture.ErrOwnership)
	_, _, err = store.ReserveSnapshot(ctx, first.Owner, run)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	reader, _, err := store.ReserveSnapshot(ctx, second.Owner, run)
	require.NoError(t, err)
	require.NoError(t, reader.Discard(ctx))
}

func TestReserveSnapshot(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "snapshot reservation")
	txm := postgres.NewTransactionManager(pool)
	store, owner, _, _ := seedReader(t, pool, txm)
	owner.SlotName = "new_orders"
	run := boundRun(t, pool, owner)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	_, _, err := store.ReserveSnapshot(t.Context(), owner, run)
	require.Error(t, err)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		_, _, err := store.ReserveSnapshot(ctx, owner, run)
		require.Error(t, err)
		return nil
	}))
	// A rejected binding must leave the slot name available for a valid setup.
	wrong := run
	wrong.Ref = "another"
	_, _, err = store.ReserveSnapshot(ctx, owner, wrong)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	reader, generation, err := store.ReserveSnapshot(ctx, owner, run)
	require.NoError(t, err)
	require.NotZero(t, generation)
	require.Zero(t, reader.End())
	_, _, err = store.ReserveSnapshot(ctx, owner, run)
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
	abandoned, id, err := store.ReserveSnapshot(ctx, owner, run)
	require.NoError(t, err)
	require.NoError(t, abandoned.Discard(ctx))
	_, err = store.Resume(ctx, owner, id)
	require.Error(t, err)
	_, _, err = store.ReserveSnapshot(ctx, owner, run)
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
	_, id, err = store.ReserveSnapshot(revoked, owner, run)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, id)
	var idle bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT claim_token IS NULL FROM postgres_capture_owners WHERE organization_id=$1 AND slot_name=$2", owner.OrganizationID, owner.SlotName).Scan(&idle))
	require.True(t, idle)
}
