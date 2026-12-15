package e2e

import (
	"context"
	"crypto/rand"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/testutil/containerfixture"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestMain(m *testing.M) {
	os.Exit(containerfixture.Run(m, "database"))
}

func TestCommittedCapture(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "private PostgreSQL batches")
	txm := postgres.NewTransactionManager(pool)
	secret := make([]byte, 32)
	_, err := rand.Read(secret)
	require.NoError(t, err)
	cipher, err := crypto.NewAES256(secret)
	require.NoError(t, err)
	store, err := capture.New(txm, cipher)
	require.NoError(t, err)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	f := tenantfixture.SeedPipelineBoundary(t, tx, true)
	var org int32
	require.NoError(t, tx.QueryRow(ctx, "UPDATE data_sources SET is_active=true WHERE id=$1 RETURNING organization_id", f.Source[0]).Scan(&org))
	require.NoError(t, tx.Commit(ctx))
	owner := postgrescapture.Owner{
		OrganizationID: org, ProjectEnvironmentID: int64(f.Enabled), PipelineVersionID: f.Versions[0],
		DataSourceID: int64(f.Source[0]), DataSourceRefID: int64(f.Refs[0]), SourceStepSlug: "orders",
		SystemID: 8, SlotName: "orders", Digest: [32]byte{1},
	}
	generation, err := postgrescapture.Enroll(ctx, pool, owner)
	require.NoError(t, err)
	token, err := postgrescapture.Claim(ctx, pool, owner, generation)
	require.NoError(t, err)
	key := postgrescapture.ClaimKey{OrganizationID: org, Generation: generation, Token: token}
	empty, err := store.Committed(ctx, key)
	require.NoError(t, err)
	require.Zero(t, empty)
	snapshot := capture.Batch{End: 10, Data: []byte("complete snapshot")}
	require.Error(t, store.Save(ctx, key, 0, snapshot))
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return store.Save(ctx, key, 0, snapshot)
	}))
	saved, err := postgrescapture.Read(ctx, pool, key)
	require.NoError(t, err)
	require.NotContains(t, string(saved.Ciphertext), string(snapshot.Data))

	change := capture.Batch{End: 20, Data: []byte("committed change")}
	err = txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		require.NoError(t, store.Save(ctx, key, snapshot.End, change))
		got, err := store.Committed(ctx, key)
		require.Error(t, err)
		require.Zero(t, got)
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, postgrescapture.Release(ctx, pool, org, generation, token))
	key.Token, err = postgrescapture.Claim(ctx, pool, owner, generation)
	require.NoError(t, err)
	got, err := store.Committed(ctx, key)
	require.NoError(t, err)
	require.Equal(t, snapshot, got)

	// A valid ciphertext from an earlier position cannot advance feedback.
	require.NoError(t, postgrescapture.Save(ctx, pool, key, snapshot.End, postgrescapture.Checkpoint{End: change.End, Ciphertext: saved.Ciphertext}))
	got, err = store.Committed(ctx, key)
	require.Error(t, err)
	require.Zero(t, got)

	owner.SlotName = "another"
	second, err := postgrescapture.Enroll(ctx, pool, owner)
	require.NoError(t, err)
	token, err = postgrescapture.Claim(ctx, pool, owner, second)
	require.NoError(t, err)
	foreign := postgrescapture.ClaimKey{OrganizationID: org, Generation: second, Token: token}
	require.NoError(t, postgrescapture.Save(ctx, pool, foreign, 0, saved))
	got, err = store.Committed(ctx, foreign)
	require.Error(t, err)
	require.Zero(t, got)
}
