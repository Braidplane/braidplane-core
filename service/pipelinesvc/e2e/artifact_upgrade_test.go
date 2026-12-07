package e2e

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
	target, err := e2edb.PostgresConfigFromEnv().DatabaseURLFor(name)
	require.NoError(t, err)
	migrationURL, err := postgres.MigrationDatabaseURL(target, "core_schema_migrations")
	require.NoError(t, err)
	catalog, err := postgres.EmbeddedMigrationCatalog()
	require.NoError(t, err)
	entries, err := fs.ReadDir(catalog, ".")
	require.NoError(t, err)
	legacy, upgraded := fstest.MapFS{}, fstest.MapFS{}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".up.sql") || entry.Name() >= "000019_" {
			continue
		}
		raw, err := fs.ReadFile(catalog, entry.Name())
		require.NoError(t, err)
		upgraded[entry.Name()] = &fstest.MapFile{Data: raw}
		if entry.Name() < "000018_" {
			legacy[entry.Name()] = upgraded[entry.Name()]
		}
	}
	pool, err := pgxpool.New(ctx, target)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	var selectedDatabase string
	require.NoError(t, pool.QueryRow(ctx, "SELECT current_database()").Scan(&selectedDatabase))
	require.Equal(t, name, selectedDatabase)
	changed, err := postgres.ApplyMigrationCatalog(migrationURL, legacy)
	require.NoError(t, err)
	require.True(t, changed)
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

	legacyReceipt := uuid.New().String()
	const legacyDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const finalPath, stagingPath = "/fixture/final.csv", "/fixture/staged.csv"
	var legacyConfirmed time.Time
	require.NoError(t, pool.QueryRow(ctx, `WITH effect AS (
        INSERT INTO pipeline_sink_effects(project_environment_id,run_slug,sink_step_slug,idempotency_key,idempotency_class,
            replay_method,replay_decision,state,succeeded_at)
        VALUES ($1,'template','deliver',$2,'deduplicated_by_ledger','effect_ledger','fixture','succeeded',clock_timestamp())
        RETURNING project_environment_id,run_slug,sink_step_slug,idempotency_key
    ) INSERT INTO pipeline_artifact_deliveries (id,organization_id,project_id,project_environment_id,producer_attempt_slug,
        sink_step_slug,effect_key,producer_version_id,deployment_id,deployment_resolution_digest,write_query_id,write_query_updated_at,
        data_source_id,source_config_digest,credential_id,credential_updated_at,final_path,staging_path,size_bytes,sha256,
        publish_request_id,submitted_at,submission_token,permit_spent_at,confirmed_at)
    SELECT $2::uuid,pe.organization_id,pe.project_id,pe.id,r.run_slug,effect.sink_step_slug,effect.idempotency_key,
        r.pipeline_version_id,123,'fixture-deployment',1,NOW(),1,'fixture-source',1,NOW(),$3,$4,4,$5,
        gen_random_uuid(),NOW(),gen_random_uuid(),NOW(),NOW()
    FROM effect JOIN pipeline_runs r ON (r.project_environment_id,r.run_slug)=(effect.project_environment_id,effect.run_slug)
    JOIN project_environments pe ON pe.id=effect.project_environment_id
    RETURNING confirmed_at`, environment, legacyReceipt, finalPath, stagingPath, legacyDigest).Scan(&legacyConfirmed))

	changed, err = postgres.ApplyMigrationCatalog(migrationURL, upgraded)
	require.NoError(t, err)
	require.True(t, changed)
	state, err := postgres.ReadMigrationState(ctx, pool, "core_schema_migrations")
	require.NoError(t, err)
	require.EqualValues(t, 18, state.Version)
	_, err = postgres.EvaluateMigrationPreflight(state, 17)
	require.ErrorContains(t, err, "ahead of required version 17")

	var kind, format, gotFinalPath, gotStagingPath, digest string
	var size int64
	var confirmed time.Time
	require.NoError(t, pool.QueryRow(ctx, `SELECT storage_kind,artifact_format,final_path,staging_path,size_bytes,sha256,confirmed_at
        FROM pipeline_artifact_deliveries WHERE id=$1 AND project_environment_id=$2`, legacyReceipt, environment).
		Scan(&kind, &format, &gotFinalPath, &gotStagingPath, &size, &digest, &confirmed))
	require.Equal(t, "ftp", kind)
	require.Equal(t, "csv", format)
	require.Equal(t, finalPath, gotFinalPath)
	require.Equal(t, stagingPath, gotStagingPath)
	require.EqualValues(t, 4, size)
	require.Equal(t, legacyDigest, digest)
	require.Equal(t, legacyConfirmed, confirmed)
	for _, statement := range []string{
		`UPDATE pipeline_artifact_deliveries SET storage_kind='s3' WHERE id=$1`,
		`UPDATE pipeline_artifact_deliveries SET artifact_format='parquet' WHERE id=$1`,
	} {
		_, err := pool.Exec(ctx, statement, legacyReceipt)
		var rewrite *pgconn.PgError
		require.ErrorAs(t, err, &rewrite)
		require.Equal(t, "23514", rewrite.Code)
	}

	var gate bool
	var jobID int64
	var jobState string
	var persisted jobs.PipelineRunExecutionArgs
	require.NoError(t, pool.QueryRow(ctx, `SELECT public.pipeline_artifact_handoffs_active(), id, state::text, args
        FROM river_job WHERE kind='pipeline_run_execution' AND args->>'run_slug'='ordinary-queued'`).Scan(&gate, &jobID, &jobState, &persisted))
	require.False(t, gate)
	require.Equal(t, "available", jobState)
	// The production executor requires the current schema.
	changed, err = postgres.ApplyMigrationCatalog(migrationURL, catalog)
	require.NoError(t, err)
	require.True(t, changed)
	var upgradedArgs jobs.PipelineRunExecutionArgs
	require.NoError(t, pool.QueryRow(ctx, `SELECT state::text, args FROM river_job WHERE id=$1`, jobID).Scan(&jobState, &upgradedArgs))
	require.Equal(t, "available", jobState)
	require.Equal(t, persisted, upgradedArgs)
	executor, _ := newCompletionTestExecutor(t, pool)
	require.NoError(t, executor.ExecuteQueuedPipelineRun(ctx, upgradedArgs))
	run, err := executor.GetRun(ctx, org, defaultProjectSlug, env, "ordinary-queued")
	require.NoError(t, err)
	require.Equal(t, "succeeded", run.Metadata.Status)
}
