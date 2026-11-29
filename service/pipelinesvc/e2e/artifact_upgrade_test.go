package e2e

import (
	"context"
	"io/fs"
	"net/url"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func TestArtifactUpgradePreservesOrdinaryQueuedWork(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	admin := e2edb.OpenPostgresPool(t, "artifact handoff upgrade")
	name := "artifact_upgrade_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	db := pgx.Identifier{name}.Sanitize()
	_, err := admin.Exec(ctx, "CREATE DATABASE "+db)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec(context.Background(), "DROP DATABASE "+db+" WITH (FORCE)")
		require.NoError(t, err)
	})
	target, err := url.Parse(e2edb.PostgresConfigFromEnv().DatabaseURL)
	require.NoError(t, err)
	target.Path = "/" + name
	migrationURL, err := postgres.MigrationDatabaseURL(target.String(), "core_schema_migrations")
	require.NoError(t, err)
	catalog, err := postgres.EmbeddedMigrationCatalog()
	require.NoError(t, err)
	entries, err := fs.ReadDir(catalog, ".")
	require.NoError(t, err)
	legacy, upgraded := fstest.MapFS{}, fstest.MapFS{}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".up.sql") || entry.Name() >= "000017_" {
			continue
		}
		raw, err := fs.ReadFile(catalog, entry.Name())
		require.NoError(t, err)
		upgraded[entry.Name()] = &fstest.MapFile{Data: raw}
		if entry.Name() < "000016_" {
			legacy[entry.Name()] = upgraded[entry.Name()]
		}
	}
	changed, err := postgres.ApplyMigrationCatalog(migrationURL, legacy)
	require.NoError(t, err)
	require.True(t, changed)

	pool, err := pgxpool.New(ctx, target.String())
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	org, env := slug.Slug("artifact-upgrade"), slug.Slug("test")
	environment := seedCompletionSource(t, pool, org, defaultProjectSlug, env, "ordinary")
	var hash string
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,
        pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug)
        SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,
            'ordinary-queued',source_environment_slug,'queued',0,'fetch','{}','manual','ordinary-queued'
        FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template' RETURNING pipeline_version_spec_hash`, environment).Scan(&hash))
	client, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	enqueuer, err := producer.NewPipelineRunProducer(queue.NewEnqueuer(client), pipelineruns.New())
	require.NoError(t, err)
	at := time.Now().UTC()
	args := jobs.PipelineRunExecutionArgs{
		OrganizationSlug: org, ProjectSlug: defaultProjectSlug, EnvironmentSlug: env, PipelineSlug: "ordinary",
		PipelineVersionHash: hash, RunSlug: "ordinary-queued", AcceptedAt: at, Actor: model.SystemEventActor(),
		Source: pipelinerun.NormalizeAttemptSource(pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeManual, Entrypoint: model.PipelineRunSourceEntrypointUI,
			ActorType: model.EventActorTypeSystem, EnvironmentSlug: env, Summary: "Ordinary fixture run",
		}, "ordinary-queued"),
	}
	require.NoError(t, postgres.NewTransactionManager(pool).RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		_, err := enqueuer.EnqueuePipelineRunExecution(ctx, db, args)
		return err
	}))

	changed, err = postgres.ApplyMigrationCatalog(migrationURL, upgraded)
	require.NoError(t, err)
	require.True(t, changed)
	state, err := postgres.ReadMigrationState(ctx, pool, "core_schema_migrations")
	require.NoError(t, err)
	require.EqualValues(t, 16, state.Version)
	_, err = postgres.EvaluateMigrationPreflight(state, 15)
	require.ErrorContains(t, err, "ahead of required version 15")

	var gate bool
	var jobState string
	var persisted jobs.PipelineRunExecutionArgs
	require.NoError(t, pool.QueryRow(ctx, `SELECT public.pipeline_artifact_handoffs_active(), state::text, args
        FROM river_job WHERE kind='pipeline_run_execution' AND args->>'run_slug'='ordinary-queued'`).Scan(&gate, &jobState, &persisted))
	require.False(t, gate)
	require.Equal(t, "available", jobState)
	executor, _ := newCompletionTestExecutor(t, pool)
	require.NoError(t, executor.ExecuteQueuedPipelineRun(ctx, persisted))
	run, err := executor.GetRun(ctx, org, defaultProjectSlug, env, "ordinary-queued")
	require.NoError(t, err)
	require.Equal(t, "succeeded", run.Metadata.Status)
}
