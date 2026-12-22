package e2e

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/testutil/containerfixture"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	triggers "github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
)

func TestMain(m *testing.M) {
	os.Exit(containerfixture.Run(m, "database"))
}

func TestScheduleOccurrencePersistence(t *testing.T) {
	ctx := t.Context()
	db := e2edb.OpenIsolatedPostgresPool(t, "schedule occurrence")
	_, err := db.Exec(ctx, `
 WITH org AS (INSERT INTO organizations(name,slug) VALUES ('Warehouse','warehouse') RETURNING id),
 project AS (INSERT INTO projects(organization_id,name,slug) SELECT id,'Sales','sales' FROM org RETURNING id,organization_id),
 env AS (INSERT INTO environments(organization_id,name,slug) SELECT id,'Production','prod' FROM org RETURNING id),
 link AS (INSERT INTO project_environments(organization_id,project_id,environment_id)
 SELECT project.organization_id,project.id,env.id FROM project,env RETURNING id,project_id),
 versions AS (INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_jsonb,spec_hash)
 SELECT id,'orders','{}',hash FROM project CROSS JOIN (VALUES ('sha256:orders'),('sha256:older')) v(hash)),
 spec AS (INSERT INTO pipeline_specs(project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit)
 SELECT id,'orders','Orders','{}','sha256:orders','orders.json','main','abcdef' FROM project RETURNING id)
 INSERT INTO pipeline_triggers(project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,version_policy,
 schedule_cron,schedule_timezone,schedule_misfire_policy,schedule_preflight_lead_minutes,created_by_actor_type,updated_by_actor_type)
 SELECT link.project_id,link.id,spec.id,'orders','daily','Daily','schedule',true,'latest_deployed','0 8 * * *','UTC','skip',15,'system','system' FROM link,spec`)
	require.NoError(t, err)
	r := triggers.NewRepository()
	at := time.Now().UTC().Truncate(24 * time.Hour).Add(32 * time.Hour)
	ref := triggers.ScheduleFireExecutionRef{OrgSlug: "warehouse", ProjectSlug: "sales", EnvironmentSlug: "prod", TriggerSlug: "daily", TriggerRevision: 1, ScheduledFireAt: at}
	due := at.Add(-15 * time.Minute)
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	claimed, err := r.ClaimSchedulePreflight(ctx, tx, ref, due)
	require.NoError(t, err)
	require.True(t, claimed)
	require.ErrorIs(t, r.BindSchedulePreflightWorker(ctx, tx, ref, 999), xerror.Unexpected())
	require.NoError(t, tx.Rollback(ctx))
	claimed, err = r.ClaimSchedulePreflight(ctx, db, ref, due)
	require.NoError(t, err)
	require.True(t, claimed)
	claimed, err = r.ClaimSchedulePreflight(ctx, db, ref, at.Add(-time.Minute))
	require.NoError(t, err)
	require.False(t, claimed)
	upcoming, err := r.ListUpcomingSchedulePreflights(ctx, db, "warehouse", "sales", "prod", "daily")
	require.NoError(t, err)
	require.Len(t, upcoming, 1)
	require.True(t, due.Equal(upcoming[0].PreflightAt))
	require.True(t, at.Equal(upcoming[0].ScheduledFireAt))
	foreign := ref
	foreign.OrgSlug = "other"
	require.ErrorIs(t, r.SaveSchedulePreflight(ctx, db, foreign, triggers.SchedulePreflightProgress{}), xerror.Unexpected())

	progress := triggers.SchedulePreflightProgress{CompletedAt: &due, Diagnostics: []model.PipelineSchedulePreflightDiagnostic{{Code: "ready", Message: "Orders ready"}}}
	require.NoError(t, r.SaveSchedulePreflight(ctx, db, ref, progress))
	require.ErrorIs(t, r.SaveSchedulePreflight(ctx, db, ref, triggers.SchedulePreflightProgress{}), xerror.Unexpected())
	upcoming, err = r.ListUpcomingSchedulePreflights(ctx, db, "warehouse", "sales", "prod", "daily")
	require.NoError(t, err)
	require.Len(t, upcoming, 1)
	require.Equal(t, progress.Diagnostics, upcoming[0].Diagnostics)
	require.NotNil(t, upcoming[0].CompletedAt)
	require.True(t, due.Equal(*upcoming[0].CompletedAt))

	claim := triggers.ScheduleFireClaim{OrgSlug: "warehouse", ProjectSlug: "sales", EnvironmentSlug: "prod", TriggerSlug: "daily", TriggerRevision: 1, ScheduledFireAt: at, ActualFireAt: at, MisfireResult: model.PipelineTriggerScheduleMisfireResultOnTime}
	fire, err := r.ClaimScheduleFire(ctx, db, claim)
	require.NoError(t, err)
	require.True(t, fire.Claimed)
	again, err := r.ClaimScheduleFire(ctx, db, claim)
	require.NoError(t, err)
	require.False(t, again.Claimed)
	require.Equal(t, fire.FireSlug, again.FireSlug)
	claim.OrgSlug = "other"
	_, err = r.ClaimScheduleFire(ctx, db, claim)
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerNotFound)
	require.ErrorIs(t, r.MarkScheduleFireRunning(ctx, db, foreign), triggers.ErrPipelineTriggerNotFound)
	completion := triggers.ScheduleFireCompletion{OrgSlug: "other", ProjectSlug: "sales", EnvironmentSlug: "prod", TriggerSlug: "daily", TriggerRevision: 1, ScheduledFireAt: at, Status: "failed"}
	require.ErrorIs(t, r.CompleteScheduleFire(ctx, db, completion), triggers.ErrPipelineTriggerNotFound)
	completion.OrgSlug = ref.OrgSlug
	require.NoError(t, r.MarkScheduleFireRunning(ctx, db, ref))

	require.NoError(t, r.CompleteScheduleFire(ctx, db, completion))
	completion.Status = "succeeded"
	require.ErrorIs(t, r.CompleteScheduleFire(ctx, db, completion), triggers.ErrPipelineTriggerNotFound)
	fires, err := r.ListScheduleFiresForTrigger(ctx, db, "warehouse", "sales", "prod", "daily", model.ListRequest{})
	require.NoError(t, err)
	require.Len(t, fires, 1)
	require.Equal(t, model.PipelineScheduleFireStatusFailed, fires[0].Status)

	retry := triggers.TriggerRetryAttemptRecord{
		OrgSlug: "warehouse", ProjectSlug: "sales", EnvironmentSlug: "prod", TriggerSlug: "daily", TriggerRevision: 1,
		Status: model.PipelineTriggerRetryAttemptStatusQueued, PipelineSlug: "orders", PipelineVersionSpecHash: "sha256:orders",
		VersionPolicy:    model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed},
		RetryPolicy:      model.PipelineTriggerRetryPolicy{Enabled: true, MaxAttempts: 3, BackoffStrategy: model.PipelineTriggerBackoffStrategyFixed, InitialDelaySeconds: 60, MaxDelaySeconds: 60},
		Source:           pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule, Summary: "Scheduled orders", Entrypoint: model.PipelineRunSourceEntrypointScheduler, ActorType: model.EventActorTypeSystem, ParameterKeys: []string{}},
		RuntimeInputKeys: []string{}, RootRunSlug: fire.FireSlug, RetryOfRunSlug: fire.FireSlug, RunSlug: "orders-retry", AttemptNumber: 2, ScheduledAt: at.Add(time.Minute),
	}
	first, err := r.RecordTriggerRetryAttempt(ctx, db, retry)
	require.NoError(t, err)
	retry.ScheduledAt = at.Add(time.Hour)
	duplicate, err := r.RecordTriggerRetryAttempt(ctx, db, retry)
	require.NoError(t, err)
	require.Equal(t, first.AttemptSlug, duplicate.AttemptSlug)
	require.True(t, at.Add(time.Minute).Equal(duplicate.ScheduledAt))
	retry.OrgSlug = "other"
	_, err = r.RecordTriggerRetryAttempt(ctx, db, retry)
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerNotFound)
	require.ErrorIs(t, r.MarkTriggerRetryAttemptRunning(ctx, db, "other", "sales", "prod", first.AttemptSlug), triggers.ErrPipelineTriggerNotFound)
	require.ErrorIs(t, r.CompleteTriggerRetryAttempt(ctx, db, "other", "sales", "prod", first.AttemptSlug, model.PipelineTriggerRetryAttemptStatusFailed, nil, nil), triggers.ErrPipelineTriggerNotFound)
	var count int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_trigger_retry_attempts WHERE root_run_slug=$1`, fire.FireSlug).Scan(&count))
	require.Equal(t, 1, count)
	stored, err := r.LoadTriggerRetryAttemptForExecution(ctx, db, "warehouse", "sales", "prod", first.AttemptSlug)
	require.NoError(t, err)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusQueued, stored.Status)
	require.True(t, at.Add(time.Minute).Equal(stored.ScheduledAt))

	require.NoError(t, r.MarkTriggerRetryAttemptRunning(ctx, db, "warehouse", "sales", "prod", first.AttemptSlug))
	require.ErrorIs(t, r.MarkTriggerRetryAttemptRunning(ctx, db, "warehouse", "sales", "prod", first.AttemptSlug), triggers.ErrPipelineTriggerNotFound)
	require.ErrorIs(t, r.CompleteTriggerRetryAttempt(ctx, db, "other", "sales", "prod", first.AttemptSlug, model.PipelineTriggerRetryAttemptStatusFailed, nil, nil), triggers.ErrPipelineTriggerNotFound)
	require.NoError(t, r.CompleteTriggerRetryAttempt(ctx, db, "warehouse", "sales", "prod", first.AttemptSlug, model.PipelineTriggerRetryAttemptStatusSucceeded, nil, nil))
	require.ErrorIs(t, r.CompleteTriggerRetryAttempt(ctx, db, "warehouse", "sales", "prod", first.AttemptSlug, model.PipelineTriggerRetryAttemptStatusFailed, nil, nil), triggers.ErrPipelineTriggerNotFound)

	_, err = r.ResolvePinnedVersionHash(ctx, db, "warehouse", "sales", "orders", "sha256:o")
	require.ErrorIs(t, err, triggers.ErrPipelineVersionAmbiguous)
	_, err = r.FindPipelineTriggerBySlug(ctx, db, "other", "sales", "prod", "daily")
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerNotFound)
	_, err = r.UpdatePipelineTrigger(ctx, db, "other", "sales", "prod", "daily", triggers.UpdatePipelineTriggerParams{})
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerNotFound)
	require.ErrorIs(t, r.DeletePipelineTrigger(ctx, db, "other", "sales", "prod", "daily"), triggers.ErrPipelineTriggerNotFound)
	_, err = r.CreatePipelineTrigger(ctx, db, "other", "sales", "prod", triggers.CreatePipelineTriggerParams{Slug: "daily", PipelineSlug: "orders"})
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerDependencyMissing)
	_, err = r.ResolvePinnedVersionHash(ctx, db, "other", "sales", "orders", "sha256:o")
	require.ErrorIs(t, err, triggers.ErrPipelineVersionNotFound)
	_, err = r.FenceCompletionRetryDecision(ctx, db, "other", 1)
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerNotFound)
	require.ErrorIs(t, r.SaveCompletionRetryExecution(ctx, db, "other", 1, "orders-retry", []byte("{}")), triggers.ErrPipelineTriggerNotFound)
	_, err = r.LoadCompletionSnapshot(ctx, db, "other", "sales", "prod", 1)
	require.ErrorIs(t, err, triggers.ErrPipelineTriggerNotFound)
}
