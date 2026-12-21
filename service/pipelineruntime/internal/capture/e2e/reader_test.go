package e2e

import (
	"context"
	"crypto/rand"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestReaderDelivery(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "PostgreSQL reader delivery")
	txm := postgres.NewTransactionManager(pool)
	store, owner, generation, _ := seedReader(t, pool, txm)
	authorized := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	resume := func() (capture.Reader, error) { return store.Resume(authorized, owner, generation) }
	_, err := store.Resume(ctx, owner, generation)
	require.Error(t, err)
	attempts := 0
	denied := providercall.WithCheck(ctx, func(context.Context) error {
		attempts++
		if attempts > 1 {
			return context.Canceled
		}
		return nil
	})
	revoked, err := store.Resume(denied, owner, generation)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, revoked.End())

	// The claim commits before the checkpoint read. Losing request
	// authority between them must not leave the reader permanently busy.
	scoped := postgres.WithTransactionChecks(authorized)
	checks := 0
	postgres.AddTransactionCheck(scoped, func(context.Context, postgres.DBTX) error {
		checks++
		if checks > 1 {
			return context.Canceled
		}
		return nil
	})
	revoked, err = store.Resume(scoped, owner, generation)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, revoked.End())

	r, err := resume()
	require.NoError(t, err)
	require.Equal(t, uint64(10), r.End())
	change := capture.Batch{End: 20, Data: []byte("three changes")}
	require.Error(t, r.Complete(ctx, change))
	err = txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		require.NoError(t, r.Complete(ctx, change))
		require.Error(t, r.Discard(ctx))
		_, err := store.Resume(providercall.WithCheck(ctx, func(context.Context) error { return nil }), owner, generation)
		require.Error(t, err)
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	_, err = resume()
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	require.NoError(t, r.Discard(ctx))

	replay, err := resume()
	require.NoError(t, err)
	require.Equal(t, uint64(10), replay.End())
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return replay.Complete(ctx, change)
	}))
	next, err := resume()
	require.NoError(t, err)
	require.Equal(t, uint64(20), next.End())
	require.ErrorIs(t, replay.Discard(ctx), postgrescapture.ErrOwnership)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, next.Discard(canceled))
}

func seedReader(t *testing.T, pool *pgxpool.Pool, txm postgres.TransactionManager) (*capture.Store, postgrescapture.Owner, [16]byte, tenantfixture.PipelineBoundaryFixture) {
	t.Helper()
	ctx := t.Context()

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
	// Keep the source named like the authored ref, but bind a different source.
	var org int32
	require.NoError(t, tx.QueryRow(ctx, `INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
		SELECT organization_id,credential_id,'physical-source','Physical',type,config,true FROM data_sources WHERE id=$1
		RETURNING id,organization_id`, f.Source[0]).Scan(&f.Source[0], &org))
	_, err = tx.Exec(ctx, "UPDATE data_source_bindings SET data_source_id=$1 WHERE id=$2", f.Source[0], f.Binding)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	owner := postgrescapture.Owner{
		OrganizationID: org, ProjectEnvironmentID: int64(f.Enabled), PipelineVersionID: f.Versions[0],
		BindingID: f.Binding, DataSourceID: int64(f.Source[0]), DataSourceRefID: int64(f.Refs[0]), SourceStepSlug: "orders",
		SystemID: 8, SlotName: "orders", Digest: [32]byte{1},
	}
	generation, err := postgrescapture.Enroll(ctx, pool, owner)
	require.NoError(t, err)
	authorized := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	resume := func() (capture.Reader, error) { return store.Resume(authorized, owner, generation) }
	_, err = resume()
	require.Error(t, err)
	token, err := postgrescapture.Claim(ctx, pool, owner, generation)
	require.NoError(t, err)
	key := postgrescapture.ClaimKey{OrganizationID: org, Generation: generation, Token: token}
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return store.Save(ctx, key, 0, capture.Batch{End: 10, Data: []byte("snapshot")})
	}))
	require.NoError(t, postgrescapture.Release(ctx, pool, org, generation, token))
	return store, owner, generation, f
}
