package e2e

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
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
	os.Exit(containerfixture.Run(m, "database", "postgres-connector-test"))
}

func captureFixture(t *testing.T) (*pgxpool.Pool, *capture.Store, postgrescapture.Owner, postgrescapture.ClaimKey) {
	t.Helper()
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
		BindingID: f.Binding, DataSourceID: int64(f.Source[0]), DataSourceRefID: int64(f.Refs[0]), SourceStepSlug: "orders",
		SystemID: 8, SlotName: "orders", Digest: [32]byte{1},
	}
	generation, err := postgrescapture.Enroll(ctx, pool, owner)
	require.NoError(t, err)
	token, err := postgrescapture.Claim(ctx, pool, owner, generation)
	require.NoError(t, err)
	key := postgrescapture.ClaimKey{OrganizationID: org, Generation: generation, Token: token}
	return pool, store, owner, key
}

func TestCommittedCapture(t *testing.T) {
	ctx := t.Context()
	pool, store, owner, key := captureFixture(t)
	txm := postgres.NewTransactionManager(pool)
	org, generation, token := key.OrganizationID, key.Generation, key.Token
	_, err := store.InspectRecovery(ctx, owner, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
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
		pending, err := store.InspectRecovery(ctx, owner, generation)
		require.Error(t, err)
		require.Zero(t, pending.End())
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
	corrupt, err := store.InspectRecovery(ctx, owner, generation)
	require.NoError(t, err)
	noKey, err := store.Recover(ctx, owner, corrupt)
	require.Error(t, err)
	require.Zero(t, noKey)
	require.NoError(t, postgrescapture.Release(ctx, pool, org, generation, key.Token))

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

func TestRecoverCaptureClaim(t *testing.T) {
	ctx := t.Context()
	pool, store, owner, key := captureFixture(t)
	txm := postgres.NewTransactionManager(pool)
	org, generation, token := key.OrganizationID, key.Generation, key.Token
	save := func(k postgrescapture.ClaimKey, before, end uint64) error {
		return txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
			return store.Save(ctx, k, before, capture.Batch{End: end, Data: []byte("complete batch")})
		})
	}
	require.NoError(t, save(key, 0, 10))
	wrong := owner
	wrong.OrganizationID++
	_, err := store.InspectRecovery(ctx, wrong, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	stale, err := store.InspectRecovery(ctx, owner, generation)
	require.NoError(t, err)
	require.Equal(t, uint64(10), stale.End())
	require.NoError(t, save(key, 10, 20))
	_, err = store.Recover(ctx, owner, stale)
	require.Error(t, err)
	got, err := store.Committed(ctx, key)
	require.NoError(t, err)
	require.Equal(t, uint64(20), got.End)

	selected, err := store.InspectRecovery(ctx, owner, generation)
	require.NoError(t, err)
	_, err = store.Recover(ctx, wrong, selected)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	raw, err := postgrescapture.InspectRecovery(ctx, pool, owner, generation)
	require.NoError(t, err)
	_, err = postgrescapture.ReplaceClaim(ctx, pool, owner, raw)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	renewed, err := store.Recover(ctx, owner, selected)
	require.NoError(t, err)
	require.NotEqual(t, key.Token, renewed.Token)
	_, err = store.Recover(ctx, owner, selected)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	require.ErrorIs(t, save(key, 20, 30), postgrescapture.ErrOwnership)
	require.ErrorIs(t, postgrescapture.Release(ctx, pool, org, generation, token), postgrescapture.ErrOwnership)
	_, err = store.Committed(ctx, key)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	resumed, err := store.Committed(ctx, renewed)
	require.NoError(t, err)
	require.Equal(t, got, resumed)
	require.NoError(t, save(renewed, 20, 30))
}

func TestRecoveryWaitsForSave(t *testing.T) {
	pool, store, owner, key := captureFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	txm := postgres.NewTransactionManager(pool)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return store.Save(ctx, key, 0, capture.Batch{End: 10, Data: []byte("first")})
	}))
	prior, err := store.InspectRecovery(ctx, owner, key.Generation)
	require.NoError(t, err)

	// Establish the repeatable-read snapshot before the writer commits.
	recoverCtx := postgres.WithTransactionChecks(ctx)
	backend := make(chan int, 1)
	postgres.AddTransactionCheck(recoverCtx, func(ctx context.Context, db postgres.DBTX) error {
		var pid int
		if err := db.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
			return err
		}
		backend <- pid
		return nil
	})
	done := make(chan error, 1)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if err := store.Save(ctx, key, 10, capture.Batch{End: 20, Data: []byte("second")}); err != nil {
			return err
		}
		go func() {
			_, err := store.Recover(recoverCtx, owner, prior)
			done <- err
		}()
		var pid int
		select {
		case pid = <-backend:
		case <-ctx.Done():
			return ctx.Err()
		}
		for {
			var waiting bool
			if err := db.QueryRow(ctx, "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))", pid).Scan(&waiting); err != nil {
				return err
			}
			if waiting {
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}))
	select {
	case err := <-done:
		var failure *pgconn.PgError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "40001", failure.Code)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	got, err := store.Committed(ctx, key)
	require.NoError(t, err)
	require.Equal(t, uint64(20), got.End)
}
