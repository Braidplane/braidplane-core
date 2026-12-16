package e2e

import (
	"context"
	"crypto/rand"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/postgres/projects"
)

const bindCaptureSource = `INSERT INTO data_source_bindings
		(project_environment_id, data_source_ref_id, data_source_id, project_id, organization_id, pipeline_spec_id)
		VALUES ($1, $2, $3, $4, $5, $6)`

func seedCapture(t *testing.T) (*pgxpool.Pool, tenantfixture.PipelineBoundaryFixture, postgrescapture.Owner, int32) {
	t.Helper()
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "PostgreSQL slot ownership")
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	f := tenantfixture.SeedPipelineBoundary(t, tx, true)
	_, err = tx.Exec(ctx, "UPDATE data_sources SET is_active=true WHERE id IN ($1, $2)", f.Source[0], f.Source[1])
	require.NoError(t, err)
	_, err = tx.Exec(ctx, bindCaptureSource, f.EnabledScopes[3], f.Refs[3], f.Source[1], f.Projects[3], f.Org[1], f.Specs[3])
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	var org, other int32
	require.NoError(t, pool.QueryRow(ctx, "SELECT organization_id FROM data_sources WHERE id=$1", f.Source[0]).Scan(&org))
	require.NoError(t, pool.QueryRow(ctx, "SELECT organization_id FROM data_sources WHERE id=$1", f.Source[1]).Scan(&other))
	owner := postgrescapture.Owner{
		OrganizationID: org, ProjectEnvironmentID: int64(f.Enabled), PipelineVersionID: f.Versions[0],
		BindingID: f.Binding, DataSourceID: int64(f.Source[0]), DataSourceRefID: int64(f.Refs[0]), SourceStepSlug: "orders",
		SystemID: 1<<64 - 1, SlotName: "capture_orders", Digest: [32]byte{1},
	}
	return pool, f, owner, other
}

func TestPostgresCaptureOwnership(t *testing.T) {
	pool, f, owner, other := seedCapture(t)
	ctx := t.Context()
	org := owner.OrganizationID
	wrong := owner
	wrong.OrganizationID = other
	_, err := postgrescapture.Enroll(ctx, pool, wrong)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	checkBindingLock := func(t *testing.T) {
		t.Helper()
		_, err := pool.Exec(ctx, "SELECT id FROM data_source_bindings WHERE id=$1 FOR UPDATE NOWAIT", f.Binding)
		var failure *pgconn.PgError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "55P03", failure.Code)
	}
	setup, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = setup.Rollback(context.Background()) }()
	generation, err := postgrescapture.Enroll(ctx, setup, owner)
	require.NoError(t, err)
	require.NotZero(t, generation)
	t.Run("enrollment locks binding", checkBindingLock)
	require.NoError(t, setup.Commit(ctx))
	t.Run("claim locks binding", func(t *testing.T) {
		read, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = read.Rollback(context.WithoutCancel(ctx)) }()
		_, err = postgrescapture.Claim(ctx, read, owner, generation)
		require.NoError(t, err)
		checkBindingLock(t)
	})
	// A valid binding in another organization cannot reserve the same slot.
	require.NoError(t, pool.QueryRow(ctx, "SELECT id FROM data_source_bindings WHERE project_environment_id=$1 AND data_source_ref_id=$2", f.EnabledScopes[3], f.Refs[3]).Scan(&wrong.BindingID))
	wrong.ProjectEnvironmentID = int64(f.EnabledScopes[3])
	wrong.PipelineVersionID = f.Versions[3]
	wrong.DataSourceID, wrong.DataSourceRefID = int64(f.Source[1]), int64(f.Refs[3])
	_, err = postgrescapture.Enroll(ctx, pool, wrong)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	competitor := wrong
	wrong.SystemID--
	_, err = postgrescapture.Enroll(ctx, pool, wrong)
	require.NoError(t, err)
	wrong = owner
	wrong.SourceStepSlug = "other"
	_, err = postgrescapture.Enroll(ctx, pool, wrong)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	for _, change := range []func(*postgrescapture.Owner){
		func(o *postgrescapture.Owner) { o.OrganizationID = other },
		func(o *postgrescapture.Owner) { o.BindingID++ },
		func(o *postgrescapture.Owner) { o.DataSourceID = int64(f.Source[1]) },
		func(o *postgrescapture.Owner) { o.ProjectEnvironmentID = int64(f.EnabledScopes[2]) },
		func(o *postgrescapture.Owner) { o.PipelineVersionID = f.Versions[1] },
		func(o *postgrescapture.Owner) { o.DataSourceRefID = int64(f.Refs[1]) },
		func(o *postgrescapture.Owner) { o.SourceStepSlug = "other" },
		func(o *postgrescapture.Owner) { o.SystemID-- },
		func(o *postgrescapture.Owner) { o.SlotName += "_other" },
		func(o *postgrescapture.Owner) { o.Digest[0]++ },
	} {
		candidate := owner
		change(&candidate)
		_, err = postgrescapture.Claim(ctx, pool, candidate, generation)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	}

	type attempt struct {
		token [16]byte
		err   error
	}
	results := make(chan attempt, 2)
	for range 2 {
		go func() {
			token, err := postgrescapture.Claim(ctx, pool, owner, generation)
			results <- attempt{token, err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil {
		a, b = b, a
	}
	require.NoError(t, a.err)
	require.NotZero(t, a.token)
	require.ErrorIs(t, b.err, postgrescapture.ErrOwnership)
	require.ErrorIs(t, postgrescapture.Release(ctx, pool, other, generation, a.token), postgrescapture.ErrOwnership)
	require.NoError(t, postgrescapture.Release(ctx, pool, org, generation, a.token))

	next, err := postgrescapture.Claim(ctx, pool, owner, generation)
	require.NoError(t, err)
	require.NotEqual(t, a.token, next)
	require.ErrorIs(t, postgrescapture.Release(ctx, pool, org, generation, a.token), postgrescapture.ErrOwnership)
	_, err = postgrescapture.Claim(ctx, pool, owner, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	_, err = pool.Exec(ctx, "DELETE FROM data_source_bindings WHERE id=$1", f.Binding)
	require.NoError(t, err)
	require.NoError(t, postgrescapture.Release(ctx, pool, org, generation, next))
	_, err = postgrescapture.Claim(ctx, pool, owner, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	_, err = pool.Exec(ctx, bindCaptureSource, f.EnabledScopes[0], f.Refs[0], f.Source[0], f.Projects[0], f.Org[0], f.Specs[0])
	require.NoError(t, err)
	_, err = postgrescapture.Claim(ctx, pool, owner, generation)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)

	var orgSlug slug.Slug
	require.NoError(t, pool.QueryRow(ctx, "SELECT slug FROM organizations WHERE id=$1", org).Scan(&orgSlug))
	require.NoError(t, projects.NewRepository().Delete(ctx, pool, orgSlug, "project"))
	_, err = postgrescapture.Enroll(ctx, pool, competitor)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
}

func TestPostgresCaptureCheckpoint(t *testing.T) {
	pool, f, owner, other := seedCapture(t)
	ctx := t.Context()
	generation, err := postgrescapture.Enroll(ctx, pool, owner)
	require.NoError(t, err)
	claim := func() postgrescapture.ClaimKey {
		token, err := postgrescapture.Claim(ctx, pool, owner, generation)
		require.NoError(t, err)
		return postgrescapture.ClaimKey{OrganizationID: owner.OrganizationID, Generation: generation, Token: token}
	}
	key := claim()
	secret := make([]byte, 32)
	_, err = rand.Read(secret)
	require.NoError(t, err)
	cipher, err := crypto.NewAES256(secret)
	require.NoError(t, err)
	batch := func(end uint64, body string) postgrescapture.Checkpoint {
		data, err := cipher.Encrypt([]byte(body))
		require.NoError(t, err)
		return postgrescapture.Checkpoint{End: end, Ciphertext: data}
	}
	check := func(want postgrescapture.Checkpoint) {
		got, err := postgrescapture.Read(ctx, pool, key)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	check(postgrescapture.Checkpoint{})
	snapshot := batch(1<<63-1, "snapshot")
	require.ErrorIs(t, postgrescapture.Save(ctx, pool, key, 1, snapshot), postgrescapture.ErrOwnership)
	require.NoError(t, postgrescapture.Save(ctx, pool, key, 0, snapshot))
	change := batch(1<<63+1, "insert,update,delete")
	require.ErrorIs(t, postgrescapture.Save(ctx, pool, key, 0, change), postgrescapture.ErrOwnership)
	require.ErrorIs(t, postgrescapture.Save(ctx, pool, key, 1, change), postgrescapture.ErrOwnership)
	require.Error(t, postgrescapture.Save(ctx, pool, key, snapshot.End, snapshot))
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	require.NoError(t, postgrescapture.Save(ctx, tx, key, snapshot.End, change))
	check(snapshot)
	require.NoError(t, tx.Rollback(ctx))
	check(snapshot)
	require.NoError(t, postgrescapture.Save(ctx, pool, key, snapshot.End, change))
	require.NoError(t, postgrescapture.Release(ctx, pool, key.OrganizationID, generation, key.Token))
	stale := key
	key = claim()
	check(change)
	wrong := key
	wrong.OrganizationID = other
	for _, denied := range []postgrescapture.ClaimKey{wrong, stale} {
		_, err := postgrescapture.Read(ctx, pool, denied)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		require.ErrorIs(t, postgrescapture.Save(ctx, pool, denied, change.End, batch(change.End+1, "late")), postgrescapture.ErrOwnership)
	}
	check(change)
	_, err = pool.Exec(ctx, "DELETE FROM data_source_bindings WHERE id=$1", f.Binding)
	require.NoError(t, err)
	_, err = postgrescapture.Read(ctx, pool, key)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	var count int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM postgres_capture_checkpoints").Scan(&count))
	require.Zero(t, count)
}
