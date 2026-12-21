package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"

	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"

	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/environments"
	"github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/memberinvitations"
	"github.com/Braidplane/braidplane-core/postgres/members"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/postgres/permissions"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinesinkeffects"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/postgres/roles"
	"github.com/Braidplane/braidplane-core/postgres/users"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/environmentssvc"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/memberssvc"
	"github.com/Braidplane/braidplane-core/service/orgsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/rolessvc"
	"github.com/Braidplane/braidplane-core/service/userssvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
)

type scheduleWebhookSecrets struct{}

func (scheduleWebhookSecrets) IssuePipelineWebhookSecret(context.Context, credentialssvc.PipelineWebhookSecretParams) (credentialssvc.IssuedPipelineWebhookSecret, error) {
	return credentialssvc.IssuedPipelineWebhookSecret{}, nil
}

func (scheduleWebhookSecrets) RevokePipelineWebhookSecrets(context.Context, credentialssvc.PipelineWebhookSecretParams) error {
	return nil
}

func TestService_DispatchDueScheduleEnqueuesFireThenExecutionCreatesRunEventAndCompletesFire(t *testing.T) { // Schedule scanner intentionally crosses tenants and would see parallel schedule E2E fixtures.
	if testing.Short() {
		t.Skip("skipping real-Postgres scheduled pipeline dispatch E2E test in short mode")
	}

	ctx := context.Background()
	pool := openScheduleE2EPool(t)
	txm := postgres.NewTransactionManager(pool)
	eventsSvc := eventssvc.New(txm, events.New(), clock.New())
	eventProducer := eventtest.NewProducer(eventsSvc)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	queryExecutor := &scheduleE2EQueryExecutor{}
	sourceConfig := []byte(`{"host":"warehouse.example.test","port":5432,"database":"warehouse"}`)
	sourceService := &fakes.DataSourceService{FindBySlugFn: func(_ context.Context, _, source slug.Slug) (*datasourcessvc.DataSource, error) {
		return &datasourcessvc.DataSource{
			Slug: source, Type: model.DataSourceTypePostgres, Config: sourceConfig, IsActive: true,
			Credential: &credentialssvc.CredentialMetadata{Status: credentialssvc.CredentialStatusActive},
		}, nil
	}}
	pipelineSlug := must.Slug("scheduled-users")
	resolver := noopScheduleE2EPipelineRuntimeResolver{resolutions: []model.ResolvedPipelineDataSourceRef{
		{PipelineSlug: pipelineSlug, RefSlug: "warehouse", DataSourceSlug: "warehouse", BindingRevision: "fixture-binding"},
	}}
	proofLinks := &scheduleProofLinks{LifecycleRepository: newTestProofLinks()}
	pipelineSvc := newScheduleE2EPipelineServiceWithQueryExecutor(t, pool, txm, store, eventProducer, queryExecutor, sourceService, resolver, proofLinks)
	triggerSvc := pipelinetriggersvc.New(false, txm, pipelinetriggers.NewRepository(), scheduleCompletionValidator{}, eventProducer, scheduleWebhookSecrets{})
	enqueueClient, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	unique := time.Now().UnixNano()
	scheduleQueue := fmt.Sprintf("%s_service_e2e_%d", jobs.PipelineScheduleQueue, unique)
	scheduleProducer, err := workerproducer.NewPipelineScheduleProducerForQueue(
		queue.NewEnqueuer(enqueueClient),
		scheduleQueue,
	)
	require.NoError(t, err)
	candidateProducer, err := workerproducer.NewNotificationCandidateProducer(queue.NewEnqueuer(enqueueClient))
	require.NoError(t, err)
	retryQueue := fmt.Sprintf("%s_standing_e2e_%d", jobs.PipelineRetryQueue, unique)
	retryProducer, err := workerproducer.NewPipelineRetryProducerForQueue(queue.NewEnqueuer(enqueueClient), retryQueue)
	require.NoError(t, err)
	scheduleSvc := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineSvc, scheduleProducer, nil, pipelineschedulesvc.WithNotificationProducer(candidateProducer))
	stack := newScheduleE2EStack(pool, txm, eventProducer)

	orgSlug := must.Slug(fmt.Sprintf("schedule-dispatch-org-%d", unique))
	userSlug := must.Slug(fmt.Sprintf("schedule-dispatch-user-%d", unique))
	projectSlug := must.Slug("default")
	environmentSlug := must.Slug("scheduled")
	triggerSlug := must.Slug("daily-users")
	now := time.Date(2026, time.June, 9, 7, 0, 0, 0, time.UTC)
	seedScheduleE2EProjectEnvironment(t, pool, stack, userSlug, orgSlug, projectSlug, environmentSlug)

	pipeline := scheduleE2EPipeline(pipelineSlug)
	materializePipelines(t, ctx, store, orgSlug, projectSlug, pipeline)
	spec, err := store.FindSpec(ctx, orgSlug, projectSlug, pipelineSlug)
	require.NoError(t, err)
	require.NotNil(t, spec.CurrentVersionSpecHash)
	_, err = pipelineSvc.Deploy(ctx, orgSlug, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
		SpecHash: *spec.CurrentVersionSpecHash,
	})
	require.NoError(t, err)

	_, err = triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, model.NewPipelineTrigger{
		Name:             "Daily users",
		Slug:             triggerSlug,
		Type:             model.PipelineTriggerTypeSchedule,
		Enabled:          true,
		PipelineSlug:     pipelineSlug,
		RuntimeInputKeys: []string{"customer_id", "dry_run"},
		VersionPolicy: model.PipelineTriggerVersionPolicy{
			Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed,
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled:         false,
			MaxAttempts:     1,
			BackoffStrategy: model.PipelineTriggerBackoffStrategyNone,
		},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{
			Cron:          "0 7 * * *",
			Timezone:      "UTC",
			MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip,
		},
	}, model.SystemEventActor())
	require.NoError(t, err)

	setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, now.Add(-time.Minute))
	queueErr := xerror.Unexpected().Detail("synthetic candidate enqueue failure")
	failingSvc := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineSvc, scheduleProducer, nil,
		pipelineschedulesvc.WithNotificationProducer(testutil.FakeRunSucceededNotifier{CandidateFn: func(ctx context.Context, tx postgres.DBTX, candidate model.NotificationCandidate) error {
			require.NoError(t, candidateProducer.EnqueueCandidate(ctx, tx, candidate))
			return queueErr
		}}))
	_, err = failingSvc.DispatchDueSchedules(ctx, now.Add(2*time.Minute))
	require.ErrorIs(t, err, queueErr)
	var fireCount, candidateCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_schedule_fires f JOIN project_environments pe ON pe.id=f.project_environment_id JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id WHERE o.slug=$1`, orgSlug).Scan(&fireCount))
	require.Zero(t, fireCount, "candidate enqueue failure rolls back the skipped fire claim")
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE kind='notification_candidate' AND args->>'organization_slug'=$1`, orgSlug.String()).Scan(&candidateCount))
	require.Zero(t, candidateCount, "candidate jobs roll back with source state")
	scope := pipelinesvc.ExecutionScope{Org: orgSlug, Project: projectSlug, Environment: environmentSlug, Pipeline: pipelineSlug}
	actor := model.UserEventActor(userSlug)
	paused, err := pipelineSvc.SetExecutionControl(ctx, scope, 0, true, actor)
	require.NoError(t, err)
	require.True(t, paused.Paused)
	repeated, err := pipelineSvc.SetExecutionControl(ctx, scope, 0, true, actor)
	require.NoError(t, err)
	require.Equal(t, paused.ChangedAt, repeated.ChangedAt)
	result, err := scheduleSvc.DispatchDueSchedules(ctx, now)
	require.NoError(t, err)
	require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 1, Claimed: 1, Enqueued: 1}, result)
	for _, elapsed := range []time.Duration{2 * time.Minute, 3 * time.Minute} {
		_, err = scheduleSvc.DispatchDueSchedules(ctx, now.Add(elapsed))
		require.NoError(t, err)
	}
	var delayedJobs int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE kind = 'notification_candidate' AND args->>'organization_slug' = $1`, orgSlug.String()).Scan(&delayedJobs))
	require.Equal(t, 1, delayedJobs, "repeated scans coalesce the same delayed fire into one durable candidate job")
	delayed, err := pipelinetriggers.NewRepository().ListDelayedScheduleFiresForSystem(ctx, pool, now.Add(time.Minute))
	require.NoError(t, err)
	require.Len(t, delayed, 1)
	require.Equal(t, orgSlug, delayed[0].OrgSlug)
	require.Equal(t, pipelineSlug, delayed[0].PipelineSlug)
	executionArgs := jobs.PipelineScheduleFireExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		TriggerSlug:      triggerSlug,
		TriggerRevision:  1,
		ScheduledFireAt:  now,
	}
	requireScheduleFireExecutionJobInQueue(t, pool, scheduleQueue, executionArgs)

	runs, err := pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 1)
	require.Equal(t, "queued", runs.Items[0].Status)
	require.Empty(t, runs.Items[0].PipelineVersionSpecHash)

	held, err := pipelineSvc.GetExecutionControl(ctx, scope)
	require.NoError(t, err)
	require.EqualValues(t, 1, held.QueuedCount)
	require.Zero(t, held.ActiveCount)
	worker := consumer.NewPipelineScheduleFireExecutionWorker(scheduleSvc, nil)
	var snooze *river.JobSnoozeError
	require.ErrorAs(t, worker.Work(ctx, &river.Job[jobs.PipelineScheduleFireExecutionArgs]{Args: executionArgs}), &snooze)
	// The second dispatcher has no in-memory state from the first attempt.
	restarted := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineSvc, scheduleProducer, retryProducer)
	require.ErrorIs(t, restarted.ExecuteClaimedScheduleFire(ctx, executionArgs), pipelinesvc.ErrExecutionPaused)
	resumed, err := pipelineSvc.SetExecutionControl(ctx, scope, held.Revision, false, actor)
	require.NoError(t, err)
	require.False(t, resumed.Paused)
	require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, executionArgs))
	require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, executionArgs))
	var auditCount int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM events e JOIN organizations o ON o.id=e.organization_id
		WHERE o.slug=$1 AND e.actor_slug=$2 AND e.event_class='security_audit'
		  AND e.metadata->>'environment_slug'=$3 AND e.metadata->>'operation' IN ('execution_paused','execution_resumed')`,
		orgSlug, userSlug, environmentSlug).Scan(&auditCount))
	require.Equal(t, 2, auditCount)

	runs, err = pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 1)
	run := runs.Items[0]
	expectedRunSlug := pipelineschedulesvc.ScheduleFireClaim{
		TriggerSlug:     triggerSlug,
		ScheduledFireAt: now,
	}.FireSlug().String()
	require.Equal(t, expectedRunSlug, run.RunSlug)
	require.Equal(t, pipelineSlug.String(), run.PipelineSlug)
	require.Equal(t, model.PipelineRunSourceTypeSchedule, run.Source.Type)
	require.Equal(t, model.PipelineRunSourceEntrypointScheduler, run.Source.Entrypoint)
	require.Equal(t, model.EventActorTypeSystem, run.Source.ActorType)
	require.Nil(t, run.Source.ActorSlug)
	require.Equal(t, []string{"customer_id", "dry_run"}, run.Source.ParameterKeys)
	require.NotNil(t, run.Source.Schedule)
	require.Equal(t, triggerSlug, run.Source.Schedule.TriggerSlug)
	require.Equal(t, int64(1), run.Source.Schedule.TriggerRevision)
	require.Equal(t, "0 7 * * *", run.Source.Schedule.Cron)
	require.Equal(t, "UTC", run.Source.Schedule.Timezone)
	require.True(t, run.Source.Schedule.ScheduledFireAt.Equal(now))
	require.True(t, run.Source.Schedule.ActualFireAt.Equal(now))
	require.Equal(t, model.PipelineTriggerScheduleMisfireResultOnTime, run.Source.Schedule.MisfireResult)
	require.NotNil(t, run.Source.SourceEventSlug)

	event, err := eventsSvc.GetEvent(ctx, orgSlug, *run.Source.SourceEventSlug)
	require.NoError(t, err)
	require.Equal(t, model.EventActorTypeSystem, event.ActorType)
	require.Equal(t, model.EventEntityTypePipelineRun, event.EntityType)
	require.Equal(t, model.EventActionExecute, event.Action)
	require.Equal(t, "schedule", event.Metadata["pipeline_run_source_type"])
	require.Equal(t, "scheduler", event.Metadata["pipeline_run_source_entrypoint"])
	require.Equal(t, []any{"customer_id", "dry_run"}, event.Metadata["pipeline_run_source_parameter_keys"])
	require.Equal(t, triggerSlug.String(), event.Metadata["schedule_trigger_slug"])
	revision, ok := event.Metadata["schedule_trigger_revision"].(float64)
	require.True(t, ok)
	require.InEpsilon(t, 1, revision, 0)
	require.Equal(t, "0 7 * * *", event.Metadata["schedule_cron"])
	require.Equal(t, "UTC", event.Metadata["schedule_timezone"])
	require.Equal(t, "on_time", event.Metadata["schedule_misfire_result"])
	require.NotContains(t, fmt.Sprint(event.Metadata), "cus_123")

	completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 1, now)
	require.Equal(t, "succeeded", completion.status)
	require.NotNil(t, completion.runSlug)
	require.Equal(t, run.RunSlug, *completion.runSlug)
	require.NotNil(t, completion.sourceEventSlug)
	require.Equal(t, run.Source.SourceEventSlug.String(), *completion.sourceEventSlug)
	require.Nil(t, completion.errorSummary)
	delayed, err = pipelinetriggers.NewRepository().ListDelayedScheduleFiresForSystem(ctx, pool, now.Add(time.Minute))
	require.NoError(t, err)
	require.Empty(t, delayed, "completed fires leave the overdue scan")

	t.Run("a claimed delegated revision cannot fall back to native execution", func(t *testing.T) {
		nextFire := now.Add(24 * time.Hour)
		result, err := scheduleSvc.DispatchDueSchedules(ctx, nextFire)
		require.NoError(t, err)
		require.Equal(t, 1, result.Enqueued)
		ref := pipelineschedulesvc.ScheduleFireClaim{
			OrgSlug: orgSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug,
			TriggerSlug: triggerSlug, TriggerRevision: 1, ScheduledFireAt: nextFire,
		}
		// Model an inherited queue item whose originating grant has already been purged.
		_, err = pool.Exec(ctx, `
INSERT INTO pipeline_trigger_delegations (pipeline_trigger_id, trigger_revision, operation, operation_scope_key, issuer, audience, user_grant_id, principal_id)
SELECT trigger.id, trigger.revision, 'createPipelineTrigger', 'fixture-scope', 'https://issuer.example.test', 'https://resource.example.test', 987654, 'member:987654'
FROM pipeline_triggers trigger JOIN projects p ON p.id=trigger.project_id JOIN organizations o ON o.id=p.organization_id
WHERE o.slug=$1 AND p.slug=$2 AND trigger.slug=$3`, orgSlug, projectSlug, triggerSlug)
		require.NoError(t, err)
		var workerJobID int64
		require.NoError(t, pool.QueryRow(ctx, `
SELECT id FROM river_job WHERE queue=$1 AND kind='pipeline_schedule_fire_execution'
AND args->>'organization_slug'=$2 AND (args->>'scheduled_fire_at')::timestamptz=$3`,
			scheduleQueue, orgSlug.String(), nextFire).Scan(&workerJobID))
		_, err = pool.Exec(ctx, "UPDATE river_job SET queue=$1, state='running', attempt=1, attempted_at=now() WHERE id=$2",
			jobs.PipelineScheduleQueue, workerJobID)
		require.NoError(t, err)
		executionArgs.WorkerJobID, executionArgs.ScheduledFireAt = workerJobID, nextFire
		require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, executionArgs))

		refused, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, ref.FireSlug().String())
		require.NoError(t, err)
		require.Equal(t, "canceled", refused.Metadata.Status)
		require.Nil(t, refused.Metadata.Source.SourceEventSlug)
		completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 1, nextFire)
		require.Equal(t, "failed", completion.status)
		require.Nil(t, completion.sourceEventSlug)
	})

	t.Run("a standing schedule executes for its origin and stops after revocation", func(t *testing.T) {
		ctx := t.Context()
		version, err := store.FindVersionBySpecHash(ctx, orgSlug, projectSlug, pipelineSlug, *spec.CurrentVersionSpecHash)
		require.NoError(t, err)
		authored, err := json.Marshal(pipeline)
		require.NoError(t, err)
		compiledPlan, compiledDigest, err := contractplan.Compile(contractplan.Input{
			Source: contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/schedule.json"}, Authored: authored,
			Operations: []contractplan.Operation{{
				Step: "fetch-users", Role: "query", DataSource: "warehouse", Slug: "list-users",
				Revision: "v1", Content: json.RawMessage(`{"data":{"statement":"{\"sql\":\"SELECT 1\"}"},"parameters":[]}`),
			}},
		})
		require.NoError(t, err)
		_, err = compiledplans.NewRepository().Create(ctx, pool, orgSlug, projectSlug, compiledplans.CreateParams{
			PipelineSlug: pipelineSlug, Digest: compiledDigest, AuthoredSpecHash: version.SpecHash,
			FormatVersion: contractplan.FormatVersion, Materialization: compiledPlan,
		})
		require.NoError(t, err)
		configDigest, err := connector.PublicConfigDigest(model.DataSourceTypePostgres, sourceConfig)
		require.NoError(t, err)
		resolutionPlan, resolutionDigest, err := deploymentplan.Encode(deploymentplan.Plan{
			Organization: orgSlug, Project: projectSlug, Environment: environmentSlug, Pipeline: pipeline,
			TemplateDigest: compiledDigest, CompiledDigest: compiledDigest, CompiledPlan: compiledPlan,
			Targets: []deploymentplan.Target{{
				Step: "fetch-users", Role: "query", Reference: "warehouse", DataSource: "warehouse",
				ConfigDigest: configDigest, BindingRevision: "fixture-binding",
			}},
		})
		require.NoError(t, err)
		_, err = deploymentresolutions.NewRepository().Create(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelineSlug,
			compiledDigest, resolutionDigest, resolutionPlan)
		require.NoError(t, err)
		deploymentRepo := pipelines.New()
		deployment, err := deploymentRepo.FindDeployment(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelineSlug)
		require.NoError(t, err)
		deployed, err := deploymentRepo.Deploy(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelines.DeployParams{
			PipelineSlug: pipelineSlug, VersionID: version.ID, ExpectedRevision: &deployment.Revision, ResolutionDigest: &resolutionDigest,
			DeployedByActorType: "system",
		})
		require.NoError(t, err)

		standingSlug := must.Slug("standing-users")
		_, err = triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, model.NewPipelineTrigger{
			Name: "Standing users", Slug: standingSlug, Type: model.PipelineTriggerTypeSchedule, Enabled: true, PipelineSlug: pipelineSlug,
			VersionPolicy: model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed},
			RetryPolicy: model.PipelineTriggerRetryPolicy{
				Enabled: true, MaxAttempts: 2, BackoffStrategy: model.PipelineTriggerBackoffStrategyFixed,
				InitialDelaySeconds: 30, MaxDelaySeconds: 30,
				RetryableFailureKinds: []model.PipelineTriggerRetryFailureKind{model.PipelineTriggerRetryFailureKindDataSource},
			},
			ScheduleConfig: &model.PipelineTriggerScheduleConfig{Cron: "0 7 * * *", Timezone: "UTC", MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip},
		}, model.SystemEventActor())
		require.NoError(t, err)
		var originSlug slug.Slug
		require.NoError(t, pool.QueryRow(ctx, "UPDATE users SET verified_at=now() WHERE email=$1 RETURNING slug",
			userSlug.String()+"@example.test").Scan(&originSlug))
		const operation = "updatePipelineTrigger"
		scopeKey := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
		require.NotEmpty(t, scopeKey)
		var grantID int64
		require.NoError(t, pool.QueryRow(ctx, `
WITH origin AS (
    INSERT INTO mcp_oauth_grants (issuer, audience, client_id, member_id, authentication_version, operation_scope_keys, expires_at)
    SELECT 'https://issuer.example.test', 'https://resource.example.test', 'schedule-fixture', m.id, u.authentication_version,
        ARRAY[$4::text], now() + interval '1 hour'
    FROM organization_members m JOIN organizations o ON o.id=m.organization_id JOIN users u ON u.id=m.user_id
    WHERE o.slug=$1 AND u.email=$2
    RETURNING grant_id, member_id, issuer, audience
), binding AS (
    INSERT INTO pipeline_trigger_delegations (pipeline_trigger_id, trigger_revision, operation, operation_scope_key, issuer, audience, user_grant_id, principal_id)
    SELECT trigger.id, trigger.revision, 'updatePipelineTrigger', $4, origin.issuer, origin.audience,
        origin.grant_id, 'member:' || origin.member_id::text
    FROM pipeline_triggers trigger JOIN projects p ON p.id=trigger.project_id JOIN organizations o ON o.id=p.organization_id
    JOIN origin ON true WHERE o.slug=$1 AND trigger.slug=$3
    RETURNING user_grant_id
)
SELECT user_grant_id FROM binding`, orgSlug, userSlug.String()+"@example.test", standingSlug, scopeKey).Scan(&grantID))

		standingAt := now.Add(48 * time.Hour)
		setScheduleTriggerTimes(t, pool, orgSlug, standingSlug, standingAt.Add(-time.Minute))
		enqueue := func(trigger slug.Slug, at time.Time) jobs.PipelineScheduleFireExecutionArgs {
			t.Helper()
			result, err := scheduleSvc.DispatchDueSchedules(ctx, at)
			require.NoError(t, err)
			require.Equal(t, 1, result.Enqueued)
			var jobID int64
			require.NoError(t, pool.QueryRow(ctx, `
UPDATE river_job SET queue=$1, state='running', attempt=1, attempted_at=now()
WHERE queue=$2 AND kind='pipeline_schedule_fire_execution' AND args->>'organization_slug'=$3
    AND args->>'trigger_slug'=$4 AND (args->>'scheduled_fire_at')::timestamptz=$5 RETURNING id`,
				jobs.PipelineScheduleQueue, scheduleQueue, orgSlug.String(), trigger.String(), at).Scan(&jobID))
			return jobs.PipelineScheduleFireExecutionArgs{
				WorkerJobID: jobID, OrganizationSlug: orgSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug,
				TriggerSlug: trigger, TriggerRevision: 1, ScheduledFireAt: at,
			}
		}
		t.Run("a pinned schedule keeps the activation resolution after redeployment", func(t *testing.T) {
			ctx := t.Context()
			pinnedSlug := must.Slug("standing-pinned-users")
			_, err := triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, model.NewPipelineTrigger{
				Name: "Standing pinned users", Slug: pinnedSlug, Type: model.PipelineTriggerTypeSchedule, Enabled: true, PipelineSlug: pipelineSlug,
				VersionPolicy:  model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: &version.SpecHash},
				RetryPolicy:    model.PipelineTriggerRetryPolicy{MaxAttempts: 1, BackoffStrategy: model.PipelineTriggerBackoffStrategyNone},
				ScheduleConfig: &model.PipelineTriggerScheduleConfig{Cron: "0 6 * * *", Timezone: "UTC", MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip},
			}, model.SystemEventActor())
			require.NoError(t, err)
			capturedRevision := deployed.Revision
			_, err = pool.Exec(ctx, `
INSERT INTO pipeline_trigger_delegations (pipeline_trigger_id, trigger_revision, operation, operation_scope_key, issuer, audience,
    user_grant_id, principal_id, pinned_deployment_id, pinned_deployment_revision, pinned_resolution_digest)
SELECT pinned.id, pinned.revision, base.operation, base.operation_scope_key, base.issuer, base.audience,
    base.user_grant_id, base.principal_id, $4, $5, $6
FROM pipeline_triggers pinned
JOIN pipeline_triggers original ON original.project_environment_id=pinned.project_environment_id AND original.slug=$1
JOIN pipeline_trigger_delegations base ON (base.pipeline_trigger_id, base.trigger_revision)=(original.id, original.revision)
JOIN project_environments pe ON pe.id=pinned.project_environment_id
JOIN organizations org ON org.id=pe.organization_id
WHERE pinned.slug=$2 AND org.slug=$3`, standingSlug, pinnedSlug, orgSlug, deployed.ID, capturedRevision, resolutionDigest)
			require.NoError(t, err)
			newCapture, err := deploymentplan.Read(resolutionPlan, resolutionDigest)
			require.NoError(t, err)
			newCapture.Targets[0].BindingRevision = "changed-fixture-binding"
			newPlan, newDigest, err := deploymentplan.Encode(*newCapture)
			require.NoError(t, err)
			require.NotEqual(t, resolutionDigest, newDigest)
			_, err = deploymentresolutions.NewRepository().Create(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelineSlug,
				compiledDigest, newDigest, newPlan)
			require.NoError(t, err)
			newDeployment, err := deploymentRepo.Deploy(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelines.DeployParams{
				PipelineSlug: pipelineSlug, VersionID: version.ID, ExpectedRevision: &capturedRevision,
				ResolutionDigest: &newDigest, DeployedByActorType: "system",
			})
			require.NoError(t, err)
			pinnedAt := standingAt.Add(-time.Hour)
			setScheduleTriggerTimes(t, pool, orgSlug, pinnedSlug, pinnedAt.Add(-time.Minute))
			pinned := enqueue(pinnedSlug, pinnedAt)
			before := queryExecutor.Snapshot()
			require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, pinned))
			completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, pinnedSlug, 1, pinnedAt)
			require.NotNil(t, completion.runSlug)
			run, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, *completion.runSlug)
			require.NoError(t, err)
			require.Equal(t, "succeeded", completion.status, "%+v", run.Timeline.Failure)
			require.Equal(t, originSlug, *run.Metadata.Source.ActorSlug)
			require.Equal(t, before+1, queryExecutor.Snapshot())
			var digest string
			var revision int64
			require.NoError(t, pool.QueryRow(ctx, `SELECT r.deployment_resolution_digest, r.deployment_revision
FROM pipeline_runs r JOIN project_environments pe ON pe.id=r.project_environment_id
JOIN organizations org ON org.id=pe.organization_id WHERE org.slug=$1 AND r.run_slug=$2`, orgSlug, *completion.runSlug).Scan(&digest, &revision))
			require.Equal(t, resolutionDigest, digest)
			require.Equal(t, capturedRevision, revision)
			_, err = pool.Exec(ctx, `UPDATE pipeline_triggers SET enabled=false WHERE id IN (SELECT tr.id
FROM pipeline_triggers tr JOIN project_environments pe ON pe.id=tr.project_environment_id
JOIN organizations org ON org.id=pe.organization_id WHERE org.slug=$1 AND tr.slug=$2)`, orgSlug, pinnedSlug)
			require.NoError(t, err)
			deployed, err = deploymentRepo.Deploy(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelines.DeployParams{
				PipelineSlug: pipelineSlug, VersionID: version.ID, ExpectedRevision: &newDeployment.Revision,
				ResolutionDigest: &resolutionDigest, DeployedByActorType: "system",
			})
			require.NoError(t, err)
		})
		standing := enqueue(standingSlug, standingAt)
		failedAt := standingAt.Add(24 * time.Hour)
		revokedRetryAt := failedAt.Add(24 * time.Hour)
		interruptedRetryAt := revokedRetryAt.Add(24 * time.Hour)
		revokedDuringRetryAt := interruptedRetryAt.Add(24 * time.Hour)
		rejectedRetryAt := revokedDuringRetryAt.Add(24 * time.Hour)
		abandonedAt := rejectedRetryAt.Add(24 * time.Hour)
		uncertainAt := abandonedAt.Add(24 * time.Hour)
		proofAt := uncertainAt.Add(24 * time.Hour)
		revokedAt := proofAt.Add(24 * time.Hour)
		ref := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: standingSlug, ScheduledFireAt: revokedAt}
		var revokedDuringRetry slug.Slug
		before := queryExecutor.Snapshot()
		queryExecutor.mu.Lock()
		queryExecutor.beforeExecute = func(ctx context.Context) error {
			target, run, actor, standing := authorization.StandingSchedulePublication(ctx)
			require.True(t, standing)
			require.Equal(t, standingSlug, target.Trigger)
			require.Equal(t, orgSlug, target.Org)
			require.Equal(t, model.EventActorTypeUser, actor.Type)
			require.Equal(t, originSlug, actor.UserSlugValue())
			for _, at := range []time.Time{failedAt, revokedRetryAt, interruptedRetryAt, revokedDuringRetryAt, rejectedRetryAt} {
				if run == (pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: standingSlug, ScheduledFireAt: at}).FireSlug() {
					return xerror.Unexpected().Detail("synthetic certain schedule failure")
				}
			}
			if run == ref.FireSlug() || run == revokedDuringRetry {
				_, err := pool.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1", grantID)
				require.NoError(t, err)
				err = authorization.RunQueuedPublication(ctx, txm, func(context.Context, postgres.DBTX) error { return nil })
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				return xerror.Join(err, writegate.ErrAcknowledgementUncertain)
			}
			return authorization.RunQueuedPublication(ctx, txm, func(context.Context, postgres.DBTX) error { return nil })
		}
		queryExecutor.mu.Unlock()
		t.Cleanup(func() {
			queryExecutor.mu.Lock()
			defer queryExecutor.mu.Unlock()
			queryExecutor.beforeExecute = nil
		})
		require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, standing))
		completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, standingSlug, 1, standingAt)
		require.NotNil(t, completion.runSlug)
		standingRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, *completion.runSlug)
		require.NoError(t, err)
		require.Equal(t, "succeeded", completion.status, "%+v", standingRun.Timeline.Failure)
		require.Equal(t, model.EventActorTypeUser, standingRun.Metadata.Source.ActorType)
		require.NotNil(t, standingRun.Metadata.Source.ActorSlug)
		require.Equal(t, originSlug, *standingRun.Metadata.Source.ActorSlug)
		require.NotNil(t, standingRun.Metadata.Source.SourceEventSlug)
		var eventActor slug.Slug
		require.NoError(t, pool.QueryRow(ctx, `
SELECT ev.actor_slug FROM events ev JOIN organizations o ON o.id=ev.organization_id WHERE o.slug=$1 AND ev.slug=$2`,
			orgSlug, *standingRun.Metadata.Source.SourceEventSlug).Scan(&eventActor))
		require.Equal(t, originSlug, eventActor)
		var checkpoint bool
		require.NoError(t, pool.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM pipeline_checkpoint c JOIN project_environments pe ON pe.id=c.project_environment_id
JOIN organizations o ON o.id=pe.organization_id WHERE o.slug=$1 AND c.run_slug=$2)`,
			orgSlug, *completion.runSlug).Scan(&checkpoint))
		require.True(t, checkpoint)
		require.Equal(t, before+1, queryExecutor.Snapshot())

		claimRetry := func(at time.Time) (jobs.PipelineTriggerRetryExecutionArgs, slug.Slug, string) {
			t.Helper()
			require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, enqueue(standingSlug, at)))
			failed := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, standingSlug, 1, at)
			require.Equal(t, "failed", failed.status)
			require.NotNil(t, failed.runSlug)
			args := jobs.PipelineTriggerRetryExecutionArgs{OrganizationSlug: orgSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug}
			var retryRun slug.Slug
			require.NoError(t, pool.QueryRow(ctx, `
SELECT attempt_slug, run_slug FROM pipeline_trigger_retry_attempts WHERE retry_of_run_slug=$1 AND status='queued'`,
				*failed.runSlug).Scan(&args.RetryAttemptSlug, &retryRun))
			require.NoError(t, pool.QueryRow(ctx, `
UPDATE river_job SET queue=$1, state='running', attempt=1, attempted_at=now()
WHERE queue=$2 AND kind='pipeline_trigger_retry_execution' AND args->>'organization_slug'=$3
    AND args->>'retry_attempt_slug'=$4 RETURNING id`,
				jobs.PipelineRetryQueue, retryQueue, orgSlug.String(), args.RetryAttemptSlug.String()).Scan(&args.WorkerJobID))
			return args, retryRun, *failed.runSlug
		}
		retry, retryRunSlug, rootRunSlug := claimRetry(failedAt)
		wrongJob := retry
		wrongJob.WorkerJobID--
		require.ErrorIs(t, restarted.ExecuteTriggerRetryAttempt(ctx, wrongJob), authorization.ErrQueuedDelegationDenied)
		queuedRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, retryRunSlug.String())
		require.NoError(t, err)
		require.Equal(t, "queued", queuedRun.Metadata.Status)
		originalRevision := deployed.Revision
		newCapture, err := deploymentplan.Read(resolutionPlan, resolutionDigest)
		require.NoError(t, err)
		newCapture.Targets[0].BindingRevision = "changed-before-retry"
		newPlan, newDigest, err := deploymentplan.Encode(*newCapture)
		require.NoError(t, err)
		_, err = deploymentresolutions.NewRepository().Create(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelineSlug, compiledDigest, newDigest, newPlan)
		require.NoError(t, err)
		newDeployment, err := deploymentRepo.Deploy(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelines.DeployParams{
			PipelineSlug: pipelineSlug, VersionID: version.ID, ExpectedRevision: &originalRevision,
			ResolutionDigest: &newDigest, DeployedByActorType: "system",
		})
		require.NoError(t, err)
		// Model a pause reported after the retry is claimed but before runtime admits it.
		_, err = pool.Exec(ctx, `
CREATE FUNCTION pause_standing_retry_admission() RETURNS trigger LANGUAGE plpgsql
AS $$ BEGIN RAISE EXCEPTION USING ERRCODE = 'BP278', MESSAGE = 'synthetic execution pause'; END; $$;
CREATE TRIGGER pause_standing_retry_admission BEFORE UPDATE OF pipeline_version_id ON pipeline_runs
FOR EACH ROW WHEN (OLD.pipeline_version_id IS NULL AND NEW.pipeline_version_id IS NOT NULL AND NEW.source_attempt_number = 2)
EXECUTE FUNCTION pause_standing_retry_admission();`)
		require.NoError(t, err)
		paused := restarted.ExecuteTriggerRetryAttempt(ctx, retry)
		_, err = pool.Exec(ctx, `DROP TRIGGER pause_standing_retry_admission ON pipeline_runs; DROP FUNCTION pause_standing_retry_admission()`)
		require.NoError(t, err)
		require.ErrorIs(t, paused, pipelinesvc.ErrExecutionPaused)
		queuedRun, err = pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, retryRunSlug.String())
		require.NoError(t, err)
		require.Equal(t, "queued", queuedRun.Metadata.Status)
		require.Equal(t, before+1, queryExecutor.Snapshot())
		require.NoError(t, restarted.ExecuteTriggerRetryAttempt(ctx, retry))
		require.NoError(t, restarted.ExecuteTriggerRetryAttempt(ctx, retry))
		require.Equal(t, before+2, queryExecutor.Snapshot())
		retryRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, retryRunSlug.String())
		require.NoError(t, err)
		require.Equal(t, "succeeded", retryRun.Metadata.Status, "%+v", retryRun.Timeline.Failure)
		require.Equal(t, version.SpecHash, retryRun.Metadata.PipelineVersionSpecHash)
		require.Equal(t, originSlug, *retryRun.Metadata.Source.ActorSlug)
		require.Equal(t, rootRunSlug, retryRun.Metadata.Source.RootRunSlug.String())
		require.Equal(t, 2, retryRun.Metadata.Source.AttemptNumber)
		require.NotNil(t, retryRun.Metadata.Source.SourceEventSlug)
		rootRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, rootRunSlug)
		require.NoError(t, err)
		require.NotNil(t, rootRun.Metadata.Source.SourceEventSlug)
		require.NotEqual(t, rootRun.Metadata.Source.SourceEventSlug, retryRun.Metadata.Source.SourceEventSlug)
		require.NoError(t, pool.QueryRow(ctx, `
SELECT ev.actor_slug FROM events ev JOIN organizations o ON o.id=ev.organization_id WHERE o.slug=$1 AND ev.slug=$2`,
			orgSlug, *retryRun.Metadata.Source.SourceEventSlug).Scan(&eventActor))
		require.Equal(t, originSlug, eventActor)
		var retryDigest string
		var retryRevision int64
		require.NoError(t, pool.QueryRow(ctx, `SELECT deployment_resolution_digest, deployment_revision
FROM pipeline_runs WHERE run_slug=$1`, retryRunSlug).Scan(&retryDigest, &retryRevision))
		require.Equal(t, resolutionDigest, retryDigest)
		require.Equal(t, originalRevision, retryRevision)
		deployed, err = deploymentRepo.Deploy(ctx, pool, orgSlug, projectSlug, environmentSlug, pipelines.DeployParams{
			PipelineSlug: pipelineSlug, VersionID: version.ID, ExpectedRevision: &newDeployment.Revision,
			ResolutionDigest: &resolutionDigest, DeployedByActorType: "system",
		})
		require.NoError(t, err)
		triggerRepo := pipelinetriggers.NewRepository()
		require.NoError(t, triggerRepo.ReconcileLogicalRunFinalizationsForSystem(ctx, pool))
		var closedStatus string
		require.NoError(t, pool.QueryRow(ctx, `
SELECT status FROM pipeline_run_logical_closures WHERE final_attempt_run_slug=$1`, retryRunSlug).Scan(&closedStatus))
		require.Equal(t, "succeeded", closedStatus)

		refusedRetry, refusedRetryRun, _ := claimRetry(revokedRetryAt)
		_, err = pool.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1", grantID)
		require.NoError(t, err)
		require.NoError(t, restarted.ExecuteTriggerRetryAttempt(ctx, refusedRetry))
		refusedRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, refusedRetryRun.String())
		require.NoError(t, err)
		require.Equal(t, "canceled", refusedRun.Metadata.Status)
		require.Nil(t, refusedRun.Metadata.Source.SourceEventSlug)
		require.Equal(t, before+2, queryExecutor.Snapshot())
		_, err = pool.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE grant_id=$1", grantID)
		require.NoError(t, err)

		interrupted, interruptedRun, interruptedRoot := claimRetry(interruptedRetryAt)
		require.NoError(t, triggerRepo.MarkTriggerRetryAttemptRunning(ctx, pool, orgSlug, projectSlug, environmentSlug, interrupted.RetryAttemptSlug))
		require.NoError(t, pipelineSvc.StartQueuedRun(ctx, orgSlug, projectSlug, environmentSlug, interruptedRun, interruptedRetryAt))
		_, err = pool.Exec(ctx, `
UPDATE pipeline_runs run SET pipeline_version_id=$3, pipeline_version_spec_hash=$4,
    deployment_id=$5, deployment_revision=$6, deployment_resolution_digest=$7, timeline=timeline || '{"revision": 1}'::jsonb
FROM project_environments pe JOIN organizations o ON o.id=pe.organization_id
WHERE pe.id=run.project_environment_id AND o.slug=$1 AND run.run_slug=$2`,
			orgSlug, interruptedRun, version.ID, version.SpecHash, deployed.ID, deployed.Revision, resolutionDigest)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "UPDATE river_job SET state='discarded', finalized_at=now() WHERE id=$1", interrupted.WorkerJobID)
		require.NoError(t, err)
		require.NoError(t, pipelineSvc.ReconcileInterruptedRuns(ctx, interruptedRetryAt.Add(time.Minute)))
		interruptedDetail, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, interruptedRun.String())
		require.NoError(t, err)
		require.Equal(t, "canceled", interruptedDetail.Metadata.Status)
		require.Nil(t, interruptedDetail.Metadata.Source.SourceEventSlug)
		require.NotNil(t, interruptedDetail.Timeline.Failure)
		require.True(t, interruptedDetail.Timeline.Failure.OutcomeUncertain)
		interruptedFinalizations, err := triggerRepo.ListPendingRunFinalizationsForSystem(ctx, pool)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(interruptedFinalizations, func(item pipelinetriggers.PendingRunFinalization) bool {
			return item.OrgSlug == orgSlug && item.RetryAttemptSlug == interrupted.RetryAttemptSlug.String()
		}))
		interrupted.FinalizeOnly = true
		require.NoError(t, restarted.ExecuteTriggerRetryAttempt(ctx, interrupted))
		var recordedStatus string
		var followOn bool
		require.NoError(t, pool.QueryRow(ctx, `
SELECT status, EXISTS (SELECT 1 FROM pipeline_trigger_retry_attempts next WHERE next.retry_of_run_slug=$2)
FROM pipeline_trigger_retry_attempts WHERE attempt_slug=$1 AND root_run_slug=$3`,
			interrupted.RetryAttemptSlug, interruptedRun, interruptedRoot).Scan(&recordedStatus, &followOn))
		require.Equal(t, "failed", recordedStatus)
		require.False(t, followOn)

		midRetry, revokedDuringRetry, _ := claimRetry(revokedDuringRetryAt)
		require.NoError(t, restarted.ExecuteTriggerRetryAttempt(ctx, midRetry))
		midRetryRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, revokedDuringRetry.String())
		require.NoError(t, err)
		require.Equal(t, "canceled", midRetryRun.Metadata.Status)
		require.NotNil(t, midRetryRun.Timeline.Failure)
		require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, midRetryRun.Timeline.Failure.ReasonCode)
		require.True(t, midRetryRun.Timeline.Failure.AutomaticRetryProhibited)
		require.Equal(t, before+2, queryExecutor.Snapshot())
		_, err = pool.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE grant_id=$1", grantID)
		require.NoError(t, err)

		rejectedRetry, rejectedRun, rejectedRoot := claimRetry(rejectedRetryAt)
		const setProtected = `UPDATE environments e SET protected=$3 FROM organizations o
WHERE e.organization_id=o.id AND o.slug=$1 AND e.slug=$2`
		_, err = pool.Exec(ctx, setProtected, orgSlug, environmentSlug, true)
		require.NoError(t, err)
		require.NoError(t, restarted.ExecuteTriggerRetryAttempt(ctx, rejectedRetry))
		_, err = pool.Exec(ctx, setProtected, orgSlug, environmentSlug, false)
		require.NoError(t, err)
		rejected, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, rejectedRun.String())
		require.NoError(t, err)
		require.Equal(t, "failed", rejected.Metadata.Status)
		require.Equal(t, before+2, queryExecutor.Snapshot())
		require.NoError(t, triggerRepo.ReconcileLogicalRunFinalizationsForSystem(ctx, pool))
		var reason, finalRun string
		require.NoError(t, pool.QueryRow(ctx, `SELECT status, decision_reason, final_attempt_run_slug
FROM pipeline_run_logical_closures WHERE root_run_slug=$1`, rejectedRoot).Scan(&closedStatus, &reason, &finalRun))
		require.Equal(t, "failed", closedStatus)
		require.Equal(t, "execution_not_admitted", reason)
		require.Equal(t, rejectedRoot, finalRun)

		abandoned := enqueue(standingSlug, abandonedAt)
		abandonedRef := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: standingSlug, ScheduledFireAt: abandonedAt}
		_, err = pool.Exec(ctx, `
CREATE FUNCTION reject_schedule_terminal_write() RETURNS trigger LANGUAGE plpgsql
AS $$ BEGIN RAISE EXCEPTION 'synthetic schedule terminal persistence failure'; END; $$;
CREATE TRIGGER reject_schedule_terminal_write BEFORE UPDATE OF status ON pipeline_runs
FOR EACH ROW WHEN (NEW.status = 'succeeded') EXECUTE FUNCTION reject_schedule_terminal_write();
`)
		require.NoError(t, err)
		executeErr := restarted.ExecuteClaimedScheduleFire(ctx, abandoned)
		_, err = pool.Exec(ctx, `DROP TRIGGER reject_schedule_terminal_write ON pipeline_runs; DROP FUNCTION reject_schedule_terminal_write()`)
		require.NoError(t, err)
		require.Error(t, executeErr)
		runningFire := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, standingSlug, 1, abandonedAt)
		require.Equal(t, "running", runningFire.status)
		require.Nil(t, runningFire.runSlug)
		require.Equal(t, before+3, queryExecutor.Snapshot())
		_, err = pool.Exec(ctx, "UPDATE river_job SET state='retryable' WHERE id=$1", abandoned.WorkerJobID)
		require.NoError(t, err)
		reconcileAt := time.Now().UTC()
		if abandonedAt.After(reconcileAt) {
			reconcileAt = abandonedAt
		}
		require.NoError(t, pipelineSvc.ReconcileInterruptedRuns(ctx, reconcileAt.Add(time.Minute)))
		abandonedRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, abandonedRef.FireSlug().String())
		require.NoError(t, err)
		require.Equal(t, "canceled", abandonedRun.Metadata.Status)
		require.Nil(t, abandonedRun.Metadata.Source.SourceEventSlug)
		require.NotNil(t, abandonedRun.Timeline.Failure)
		require.True(t, abandonedRun.Timeline.Failure.OutcomeUncertain)
		pending, err := triggerRepo.ListPendingRunFinalizationsForSystem(ctx, pool)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(pending, func(ref pipelinetriggers.PendingRunFinalization) bool {
			return ref.OrgSlug == orgSlug && ref.TriggerSlug == standingSlug && ref.ScheduledAt.Equal(abandonedAt)
		}))
		abandoned.FinalizeOnly = true
		require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, abandoned))
		abandonedFire := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, standingSlug, 1, abandonedAt)
		require.Equal(t, "failed", abandonedFire.status)
		require.NotNil(t, abandonedFire.runSlug)
		require.Equal(t, abandonedRun.Metadata.RunSlug, *abandonedFire.runSlug)
		require.Nil(t, abandonedFire.sourceEventSlug)
		var hasClosure bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pipeline_run_logical_closures WHERE final_attempt_run_slug=$1)",
			abandonedRef.FireSlug()).Scan(&hasClosure))
		require.False(t, hasClosure)

		uncertain := enqueue(standingSlug, uncertainAt)
		uncertainRef := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: standingSlug, ScheduledFireAt: uncertainAt}
		require.NoError(t, pipelineSvc.StartQueuedRun(ctx, orgSlug, projectSlug, environmentSlug, uncertainRef.FireSlug(), uncertainAt))
		require.NoError(t, triggerRepo.MarkScheduleFireRunning(ctx, pool, pipelinetriggers.ScheduleFireExecutionRef{
			OrgSlug: orgSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug,
			TriggerSlug: standingSlug, TriggerRevision: 1, ScheduledFireAt: uncertainAt,
		}))
		// Model terminal persistence followed by a crash before updating the schedule fire.
		_, err = pool.Exec(ctx, `
UPDATE pipeline_runs run SET status='failed', ended_at=NOW(),
    pipeline_version_id=$3, pipeline_version_spec_hash=$4,
    timeline=timeline || '{"status":"failed","revision":2,"failure":{"outcome_uncertain":true,"automatic_retry_prohibited":true}}'::jsonb
FROM project_environments pe JOIN organizations o ON o.id=pe.organization_id
WHERE pe.id=run.project_environment_id AND o.slug=$1 AND run.run_slug=$2`, orgSlug, uncertainRef.FireSlug(), version.ID, version.SpecHash)
		require.NoError(t, err)
		pending, err = triggerRepo.ListPendingRunFinalizationsForSystem(ctx, pool)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(pending, func(ref pipelinetriggers.PendingRunFinalization) bool {
			return ref.OrgSlug == orgSlug && ref.TriggerSlug == standingSlug && ref.ScheduledAt.Equal(uncertainAt)
		}))
		uncertain.FinalizeOnly = true
		require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, uncertain))
		uncertainFire := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, standingSlug, 1, uncertainAt)
		require.Equal(t, "failed", uncertainFire.status)
		require.NoError(t, triggerRepo.ReconcileLogicalRunFinalizationsForSystem(ctx, pool))
		var hasRetryOrClosure bool
		require.NoError(t, pool.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM pipeline_trigger_retry_attempts WHERE retry_of_run_slug=$1)
    OR EXISTS (SELECT 1 FROM pipeline_run_logical_closures WHERE final_attempt_run_slug=$1)`,
			uncertainRef.FireSlug()).Scan(&hasRetryOrClosure))
		require.False(t, hasRetryOrClosure)
		require.Equal(t, before+3, queryExecutor.Snapshot())

		proof := enqueue(standingSlug, proofAt)
		proofRef := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: standingSlug, ScheduledFireAt: proofAt}
		proofLinks.beforeLink = func(ctx context.Context) (*proofreceipts.LifecycleLink, error) {
			_, err := pool.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1", grantID)
			require.NoError(t, err)
			return &proofreceipts.LifecycleLink{
				SpecHash:   version.SpecHash,
				Identifier: pipelineSlug.String() + ":" + version.SpecHash + ":" + deployed.DeployedAt.UTC().Format(time.RFC3339Nano),
			}, nil
		}
		require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, proof))
		proofLinks.beforeLink = nil
		require.Zero(t, proofLinks.linkAttempts)
		proofRun, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, proofRef.FireSlug().String())
		require.NoError(t, err)
		require.Equal(t, "canceled", proofRun.Metadata.Status)
		require.Nil(t, proofRun.Metadata.Source.SourceEventSlug)
		require.Equal(t, before+3, queryExecutor.Snapshot())

		// Reset the synthetic grant to exercise the separate provider refusal boundary.
		_, err = pool.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE grant_id=$1", grantID)
		require.NoError(t, err)
		revoked := enqueue(standingSlug, revokedAt)
		require.NoError(t, restarted.ExecuteClaimedScheduleFire(ctx, revoked))
		refused, err := pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, ref.FireSlug().String())
		require.NoError(t, err)
		require.Equal(t, "canceled", refused.Metadata.Status)
		require.Nil(t, refused.Metadata.Source.SourceEventSlug)
		require.NotNil(t, refused.Timeline.Failure)
		require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, refused.Timeline.Failure.ReasonCode)
		require.True(t, refused.Timeline.Failure.AutomaticRetryProhibited)
		refusedFire := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, standingSlug, 1, revokedAt)
		require.NotNil(t, refusedFire.runSlug)
		require.Equal(t, refused.Metadata.RunSlug, *refusedFire.runSlug)
		require.Nil(t, refusedFire.sourceEventSlug)
		require.Equal(t, before+3, queryExecutor.Snapshot())
		result, err := scheduleSvc.DispatchDueSchedules(ctx, revoked.ScheduledFireAt.Add(24*time.Hour))
		require.NoError(t, err)
		require.Zero(t, result.Enqueued)
		require.Positive(t, result.SkippedStanding)
	})
}

func TestService_DispatchDueScheduleUsesUpdatedEnabledTriggerRevision(t *testing.T) { // Schedule scanner intentionally crosses tenants and would see parallel schedule E2E fixtures.
	if testing.Short() {
		t.Skip("skipping real-Postgres scheduled pipeline dispatch E2E test in short mode")
	}

	ctx := context.Background()
	pool := openScheduleE2EPool(t)
	txm := postgres.NewTransactionManager(pool)
	eventsSvc := eventssvc.New(txm, events.New(), clock.New())
	eventProducer := eventtest.NewProducer(eventsSvc)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	pipelineSvc := newScheduleE2EPipelineService(t, pool, txm, store, eventProducer)
	triggerSvc := pipelinetriggersvc.New(false, txm, pipelinetriggers.NewRepository(), scheduleCompletionValidator{}, eventProducer, scheduleWebhookSecrets{})
	enqueueClient, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	unique := time.Now().UnixNano()
	scheduleQueue := fmt.Sprintf("%s_service_e2e_%d", jobs.PipelineScheduleQueue, unique)
	scheduleProducer, err := workerproducer.NewPipelineScheduleProducerForQueue(
		queue.NewEnqueuer(enqueueClient),
		scheduleQueue,
	)
	require.NoError(t, err)
	scheduleSvc := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineSvc, scheduleProducer, nil)
	stack := newScheduleE2EStack(pool, txm, eventProducer)

	orgSlug := must.Slug(fmt.Sprintf("schedule-update-org-%d", unique))
	userSlug := must.Slug(fmt.Sprintf("schedule-update-user-%d", unique))
	projectSlug := must.Slug("default")
	environmentSlug := must.Slug("scheduled")
	pipelineSlug := must.Slug("scheduled-users")
	triggerSlug := must.Slug("daily-users")
	now := time.Date(2026, time.June, 12, 9, 0, 0, 0, time.UTC)
	seedScheduleE2EProjectEnvironment(t, pool, stack, userSlug, orgSlug, projectSlug, environmentSlug)

	pipeline := scheduleE2EPipeline(pipelineSlug)
	materializePipelines(t, ctx, store, orgSlug, projectSlug, pipeline)
	spec, err := store.FindSpec(ctx, orgSlug, projectSlug, pipelineSlug)
	require.NoError(t, err)
	require.NotNil(t, spec.CurrentVersionSpecHash)
	_, err = pipelineSvc.Deploy(ctx, orgSlug, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
		SpecHash: *spec.CurrentVersionSpecHash,
	})
	require.NoError(t, err)

	_, err = triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, model.NewPipelineTrigger{
		Name:             "Disabled daily users",
		Slug:             triggerSlug,
		Type:             model.PipelineTriggerTypeSchedule,
		Enabled:          false,
		PipelineSlug:     pipelineSlug,
		RuntimeInputKeys: []string{"stale_customer_id"},
		VersionPolicy: model.PipelineTriggerVersionPolicy{
			Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed,
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled:         false,
			MaxAttempts:     1,
			BackoffStrategy: model.PipelineTriggerBackoffStrategyNone,
		},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{
			Cron:          "0 6 * * *",
			Timezone:      "UTC",
			MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip,
		},
	}, model.SystemEventActor())
	require.NoError(t, err)

	update := model.UpdatePipelineTrigger{
		Name:             "Enabled daily users",
		Type:             model.PipelineTriggerTypeSchedule,
		Enabled:          true,
		PipelineSlug:     pipelineSlug,
		RuntimeInputKeys: []string{"dry_run", "customer_id", "dry_run"},
		VersionPolicy: model.PipelineTriggerVersionPolicy{
			Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed,
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled:         false,
			MaxAttempts:     1,
			BackoffStrategy: model.PipelineTriggerBackoffStrategyNone,
		},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{
			Cron:          "0 9 * * *",
			Timezone:      "UTC",
			MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip,
		},
	}
	updated, err := triggerSvc.UpdatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, triggerSlug, update, model.SystemEventActor())
	require.NoError(t, err)
	require.Equal(t, int64(2), updated.Revision)
	require.True(t, updated.Enabled)
	require.Equal(t, []string{"customer_id", "dry_run"}, updated.RuntimeInputKeys)

	setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, now.Add(-time.Minute))
	result, err := scheduleSvc.DispatchDueSchedules(ctx, now)
	require.NoError(t, err)
	require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 1, Claimed: 1, Enqueued: 1}, result)
	executionArgs := jobs.PipelineScheduleFireExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		TriggerSlug:      triggerSlug,
		TriggerRevision:  2,
		ScheduledFireAt:  now,
	}
	requireScheduleFireExecutionJobInQueue(t, pool, scheduleQueue, executionArgs)

	update.Name = "Renamed daily users"
	edited, err := triggerSvc.UpdatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, triggerSlug, update, model.SystemEventActor())
	require.NoError(t, err)
	require.Equal(t, int64(3), edited.Revision)
	result, err = scheduleSvc.DispatchDueSchedules(ctx, now.Add(2*time.Minute))
	require.NoError(t, err)
	require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 1}, result)

	err = scheduleSvc.ExecuteClaimedScheduleFire(ctx, executionArgs)
	require.NoError(t, err)

	runs, err := pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 1)
	run := runs.Items[0]
	expectedRunSlug := pipelineschedulesvc.ScheduleFireClaim{
		TriggerSlug:     triggerSlug,
		ScheduledFireAt: now,
	}.FireSlug().String()
	require.Equal(t, expectedRunSlug, run.RunSlug)
	require.Equal(t, pipelineSlug.String(), run.PipelineSlug)
	require.Equal(t, model.PipelineRunSourceTypeSchedule, run.Source.Type)
	require.Equal(t, []string{"customer_id", "dry_run"}, run.Source.ParameterKeys)
	require.NotNil(t, run.Source.Schedule)
	require.Equal(t, triggerSlug, run.Source.Schedule.TriggerSlug)
	require.Equal(t, int64(2), run.Source.Schedule.TriggerRevision)
	require.Equal(t, "0 9 * * *", run.Source.Schedule.Cron)
	require.Equal(t, "UTC", run.Source.Schedule.Timezone)
	require.True(t, run.Source.Schedule.ScheduledFireAt.Equal(now))
	require.True(t, run.Source.Schedule.ActualFireAt.Equal(now))

	completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 2, now)
	require.Equal(t, "succeeded", completion.status)
	require.NotNil(t, completion.runSlug)
	require.Equal(t, run.RunSlug, *completion.runSlug)

	t.Run("a job cannot recreate a removed run", func(t *testing.T) {
		ctx := t.Context()
		next := now.Add(24 * time.Hour)
		setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, next.Add(-time.Minute))
		result, err := scheduleSvc.DispatchDueSchedules(ctx, next)
		require.NoError(t, err)
		require.Equal(t, 1, result.Enqueued)
		job := executionArgs
		job.TriggerRevision, job.ScheduledFireAt = edited.Revision, next
		removed := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: triggerSlug, ScheduledFireAt: next}.FireSlug()
		// Simulate an old queue entry outliving its intake. Normal retention
		// only removes terminal runs.
		require.NoError(t, pool.QueryRow(ctx, `
			DELETE FROM pipeline_runs r USING projects p, organizations o
			WHERE r.project_id=p.id AND p.organization_id=o.id AND o.slug=$1 AND p.slug=$2
			    AND r.run_slug=$3 AND r.status='queued' RETURNING r.worker_job_id`,
			orgSlug, projectSlug, removed).Scan(&job.WorkerJobID))
		require.Positive(t, job.WorkerJobID)
		require.NoError(t, scheduleSvc.ExecuteClaimedScheduleFire(ctx, job))
		require.NoError(t, scheduleSvc.ExecuteClaimedScheduleFire(ctx, job))
		failed := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, edited.Revision, next)
		require.Equal(t, "failed", failed.status)
		require.Nil(t, failed.runSlug)
		require.NotNil(t, failed.errorSummary)
		require.Equal(t, pipelineruns.ErrRunSlugReserved.Error(), *failed.errorSummary)
		_, err = pipelineSvc.GetRun(ctx, orgSlug, projectSlug, environmentSlug, removed.String())
		require.ErrorIs(t, err, pipelinesvc.ErrPipelineRunNotFound)
	})
}

func TestService_TriggerRetryAttemptRetriesFailedRunTwice(t *testing.T) { // Schedule scanner intentionally crosses tenants and would see parallel schedule E2E fixtures.
	if testing.Short() {
		t.Skip("skipping real-Postgres scheduled pipeline retry E2E test in short mode")
	}

	ctx := context.Background()
	pool := openScheduleE2EPool(t)
	txm := postgres.NewTransactionManager(pool)
	eventsSvc := eventssvc.New(txm, events.New(), clock.New())
	eventProducer := eventtest.NewProducer(eventsSvc)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	queryExecutor := &scheduleE2EQueryExecutor{
		executeResults: []scheduleE2EExecuteResult{
			{err: xerror.Unexpected().Detail("warehouse unavailable")},
			{err: xerror.Unexpected().Detail("warehouse unavailable again")},
			{},
			{err: xerror.Unexpected().Detail("next day failure")},
			{err: xerror.Unexpected().Detail("failure before an interrupted retry")},
		},
	}
	pipelineSvc := newScheduleE2EPipelineServiceWithQueryExecutor(t, pool, txm, store, eventProducer, queryExecutor, &fakes.DataSourceService{}, noopScheduleE2EPipelineRuntimeResolver{}, newTestProofLinks())
	triggerSvc := pipelinetriggersvc.New(false, txm, pipelinetriggers.NewRepository(), scheduleCompletionValidator{}, eventProducer, scheduleWebhookSecrets{})
	enqueueClient, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	enqueuer := queue.NewEnqueuer(enqueueClient)
	unique := time.Now().UnixNano()
	scheduleQueue := fmt.Sprintf("%s_service_e2e_%d", jobs.PipelineScheduleQueue, unique)
	retryQueue := fmt.Sprintf("%s_service_e2e_%d", jobs.PipelineRetryQueue, unique)
	scheduleProducer, err := workerproducer.NewPipelineScheduleProducerForQueue(enqueuer, scheduleQueue)
	require.NoError(t, err)
	retryProducer, err := workerproducer.NewPipelineRetryProducerForQueue(enqueuer, retryQueue)
	require.NoError(t, err)
	scheduleSvc := pipelineschedulesvc.New(
		txm,
		pipelinetriggers.NewRepository(),
		pipelineSvc,
		scheduleProducer,
		retryProducer,
	)
	stack := newScheduleE2EStack(pool, txm, eventProducer)

	orgSlug := must.Slug(fmt.Sprintf("schedule-retry-org-%d", unique))
	userSlug := must.Slug(fmt.Sprintf("schedule-retry-user-%d", unique))
	projectSlug := must.Slug("default")
	environmentSlug := must.Slug("scheduled")
	pipelineSlug := must.Slug("scheduled-users")
	triggerSlug := must.Slug("daily-users")
	now := time.Date(2026, time.June, 11, 7, 0, 0, 0, time.UTC)
	seedScheduleE2EProjectEnvironment(t, pool, stack, userSlug, orgSlug, projectSlug, environmentSlug)

	pipeline := scheduleE2EPipeline(pipelineSlug)
	materializePipelines(t, ctx, store, orgSlug, projectSlug, pipeline)
	spec, err := store.FindSpec(ctx, orgSlug, projectSlug, pipelineSlug)
	require.NoError(t, err)
	require.NotNil(t, spec.CurrentVersionSpecHash)
	_, err = pipelineSvc.Deploy(ctx, orgSlug, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
		SpecHash: *spec.CurrentVersionSpecHash,
	})
	require.NoError(t, err)

	trigger := model.NewPipelineTrigger{
		Name:             "Daily users",
		Slug:             triggerSlug,
		Type:             model.PipelineTriggerTypeSchedule,
		Enabled:          true,
		PipelineSlug:     pipelineSlug,
		RuntimeInputKeys: []string{"customer_id", "dry_run"},
		VersionPolicy: model.PipelineTriggerVersionPolicy{
			Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed,
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled:               true,
			MaxAttempts:           3,
			BackoffStrategy:       model.PipelineTriggerBackoffStrategyFixed,
			InitialDelaySeconds:   60,
			MaxDelaySeconds:       60,
			Jitter:                true,
			RetryableFailureKinds: []model.PipelineTriggerRetryFailureKind{model.PipelineTriggerRetryFailureKindDataSource},
		},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{
			Cron:          "0 7 * * *",
			Timezone:      "UTC",
			MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip,
		},
	}
	_, err = triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, trigger, model.SystemEventActor())
	require.NoError(t, err)

	setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, now.Add(-time.Minute))
	dispatch, err := scheduleSvc.DispatchDueSchedules(ctx, now)
	require.NoError(t, err)
	require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 1, Claimed: 1, Enqueued: 1}, dispatch)
	fireArgs := jobs.PipelineScheduleFireExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		TriggerSlug:      triggerSlug,
		TriggerRevision:  1,
		ScheduledFireAt:  now,
	}
	requireScheduleFireExecutionJobInQueue(t, pool, scheduleQueue, fireArgs)

	err = scheduleSvc.ExecuteClaimedScheduleFire(ctx, fireArgs)
	require.NoError(t, err)

	runs, err := pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 2)
	failedRun := runs.Items[0]
	if failedRun.Status == "queued" {
		failedRun = runs.Items[1]
	}
	require.Equal(t, "failed", failedRun.Status)
	require.NotNil(t, failedRun.FailureKind)
	require.Equal(t, model.PipelineTriggerRetryFailureKindDataSource.String(), *failedRun.FailureKind)
	require.Equal(t, 1, failedRun.Source.AttemptNumber)
	require.Equal(t, slug.FromString(failedRun.RunSlug), failedRun.Source.RootRunSlug)
	require.Nil(t, failedRun.Source.RetryOfRunSlug)
	require.NotNil(t, failedRun.Source.SourceEventSlug)

	completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 1, now)
	require.Equal(t, "failed", completion.status)
	require.NotNil(t, completion.runSlug)
	require.Equal(t, failedRun.RunSlug, *completion.runSlug)
	require.NotNil(t, completion.sourceEventSlug)
	require.Equal(t, failedRun.Source.SourceEventSlug.String(), *completion.sourceEventSlug)

	attempt := requireTriggerRetryAttempt(t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusQueued.String(), attempt.status)
	require.Nil(t, attempt.decisionReason)
	require.Equal(t, pipelineSlug.String(), attempt.pipelineSlug)
	require.Equal(t, *spec.CurrentVersionSpecHash, attempt.pipelineVersionSpecHash)
	require.Equal(t, []string{"customer_id", "dry_run"}, attempt.runtimeInputKeys)
	require.True(t, attempt.retryEnabled)
	require.Equal(t, int32(3), attempt.retryMaxAttempts)
	require.Equal(t, model.PipelineTriggerBackoffStrategyFixed.String(), attempt.retryBackoffStrategy)
	require.Equal(t, int32(60), attempt.retryInitialDelaySeconds)
	require.Equal(t, int32(60), attempt.retryMaxDelaySeconds)
	require.True(t, attempt.retryJitter)
	require.Equal(t, []string{model.PipelineTriggerRetryFailureKindDataSource.String()}, attempt.retryableFailureKinds)
	require.Equal(t, failedRun.RunSlug, attempt.rootRunSlug)
	require.Equal(t, failedRun.RunSlug, attempt.retryOfRunSlug)
	require.Equal(t, failedRun.RunSlug+"-retry-2", attempt.runSlug)
	require.Equal(t, int32(2), attempt.attemptNumber)
	require.NotNil(t, attempt.failureKind)
	require.Equal(t, model.PipelineTriggerRetryFailureKindDataSource.String(), *attempt.failureKind)
	require.GreaterOrEqual(t, attempt.scheduledAt.Sub(failedRun.StartedAt), 30*time.Second)
	require.LessOrEqual(t, attempt.scheduledAt.Sub(failedRun.StartedAt), time.Minute)
	require.True(t, attempt.enqueuedAt.Valid)
	require.False(t, attempt.startedAt.Valid)
	require.False(t, attempt.completedAt.Valid)
	require.Equal(t, failedRun.Source.SourceEventSlug.String(), *attempt.sourceEventSlug)
	require.Equal(t, "schedule", attempt.sourceType)
	require.Equal(t, "scheduler", attempt.sourceEntrypoint)
	require.Equal(t, "system", attempt.sourceActorType)
	require.Equal(t, []string{"customer_id", "dry_run"}, attempt.sourceParameterKeys)
	require.Equal(t, triggerSlug.String(), *attempt.sourceScheduleTriggerSlug)
	require.Equal(t, int64(1), *attempt.sourceScheduleTriggerRevision)
	require.Equal(t, "0 7 * * *", *attempt.sourceScheduleCron)
	require.Equal(t, "UTC", *attempt.sourceScheduleTimezone)

	retryArgs := jobs.PipelineTriggerRetryExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		RetryAttemptSlug: slug.FromString(attempt.attemptSlug),
		ScheduledAt:      attempt.scheduledAt,
	}
	requireTriggerRetryExecutionJob(t, pool, retryQueue, retryArgs)

	scope := pipelinesvc.ExecutionScope{Org: orgSlug, Project: projectSlug, Environment: environmentSlug, Pipeline: pipelineSlug}
	actor := model.UserEventActor(userSlug)
	pause, err := pipelineSvc.SetExecutionControl(ctx, scope, 0, true, actor)
	require.NoError(t, err)
	require.True(t, pause.Paused)
	require.Len(t, pause.Attempts, 1)
	require.Equal(t, attempt.runSlug, pause.Attempts[0].RunSlug)
	worker := consumer.NewPipelineTriggerRetryExecutionWorker(scheduleSvc, nil)
	var snooze *river.JobSnoozeError
	require.ErrorAs(t, worker.Work(ctx, &river.Job[jobs.PipelineTriggerRetryExecutionArgs]{Args: retryArgs}), &snooze)
	require.Equal(t, 1, queryExecutor.Snapshot(), "a held retry must not reach the query executor")
	_, err = pipelineSvc.SetExecutionControl(ctx, scope, pause.Revision, false, actor)
	require.NoError(t, err)
	err = scheduleSvc.ExecuteTriggerRetryAttempt(ctx, retryArgs)
	require.NoError(t, err)
	require.Equal(t, 2, queryExecutor.Snapshot())

	runs, err = pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 3)
	firstRetryRun := requirePipelineRunBySlug(t, runs.Items, attempt.runSlug)
	require.Equal(t, "failed", firstRetryRun.Status)
	require.Equal(t, attempt.pipelineVersionSpecHash, firstRetryRun.PipelineVersionSpecHash)
	require.NotNil(t, firstRetryRun.FailureKind)
	require.Equal(t, model.PipelineTriggerRetryFailureKindDataSource.String(), *firstRetryRun.FailureKind)
	require.Equal(t, 2, firstRetryRun.Source.AttemptNumber)
	require.Equal(t, slug.FromString(failedRun.RunSlug), firstRetryRun.Source.RootRunSlug)
	require.NotNil(t, firstRetryRun.Source.RetryOfRunSlug)
	require.Equal(t, slug.FromString(failedRun.RunSlug), *firstRetryRun.Source.RetryOfRunSlug)
	require.NotNil(t, firstRetryRun.Source.SourceEventSlug)
	require.NotEqual(t, failedRun.Source.SourceEventSlug.String(), firstRetryRun.Source.SourceEventSlug.String())
	require.NotNil(t, firstRetryRun.Source.Schedule)
	require.Equal(t, triggerSlug, firstRetryRun.Source.Schedule.TriggerSlug)
	require.Equal(t, int64(1), firstRetryRun.Source.Schedule.TriggerRevision)

	attempts := requireTriggerRetryAttempts(t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug)
	require.Len(t, attempts, 2)
	firstAttempt := attempts[0]
	require.Equal(t, attempt.attemptSlug, firstAttempt.attemptSlug)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusFailed.String(), firstAttempt.status)
	require.True(t, firstAttempt.startedAt.Valid)
	require.True(t, firstAttempt.completedAt.Valid)
	require.NotNil(t, firstAttempt.sourceEventSlug)
	require.Equal(t, firstRetryRun.Source.SourceEventSlug.String(), *firstAttempt.sourceEventSlug)

	secondAttempt := attempts[1]
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusQueued.String(), secondAttempt.status)
	require.Nil(t, secondAttempt.decisionReason)
	require.Equal(t, failedRun.RunSlug, secondAttempt.rootRunSlug)
	require.Equal(t, firstRetryRun.RunSlug, secondAttempt.retryOfRunSlug)
	require.Equal(t, failedRun.RunSlug+"-retry-3", secondAttempt.runSlug)
	require.Equal(t, int32(3), secondAttempt.attemptNumber)
	require.NotNil(t, secondAttempt.failureKind)
	require.Equal(t, model.PipelineTriggerRetryFailureKindDataSource.String(), *secondAttempt.failureKind)
	require.True(t, secondAttempt.retryJitter)
	require.GreaterOrEqual(t, secondAttempt.scheduledAt.Sub(firstRetryRun.StartedAt), 30*time.Second)
	require.LessOrEqual(t, secondAttempt.scheduledAt.Sub(firstRetryRun.StartedAt), time.Minute)
	require.True(t, secondAttempt.enqueuedAt.Valid)
	require.False(t, secondAttempt.startedAt.Valid)
	require.False(t, secondAttempt.completedAt.Valid)
	require.NotNil(t, secondAttempt.sourceEventSlug)
	require.Equal(t, firstRetryRun.Source.SourceEventSlug.String(), *secondAttempt.sourceEventSlug)

	secondRetryArgs := jobs.PipelineTriggerRetryExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		RetryAttemptSlug: slug.FromString(secondAttempt.attemptSlug),
		ScheduledAt:      secondAttempt.scheduledAt,
	}
	requireTriggerRetryExecutionJob(t, pool, retryQueue, secondRetryArgs)

	err = scheduleSvc.ExecuteTriggerRetryAttempt(ctx, secondRetryArgs)
	require.NoError(t, err)
	require.Equal(t, 3, queryExecutor.Snapshot())

	runs, err = pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 3)
	secondRetryRun := requirePipelineRunBySlug(t, runs.Items, secondAttempt.runSlug)
	require.Equal(t, "succeeded", secondRetryRun.Status)
	require.Equal(t, secondAttempt.pipelineVersionSpecHash, secondRetryRun.PipelineVersionSpecHash)
	require.Equal(t, 3, secondRetryRun.Source.AttemptNumber)
	require.Equal(t, slug.FromString(failedRun.RunSlug), secondRetryRun.Source.RootRunSlug)
	require.NotNil(t, secondRetryRun.Source.RetryOfRunSlug)
	require.Equal(t, slug.FromString(firstRetryRun.RunSlug), *secondRetryRun.Source.RetryOfRunSlug)
	require.NotNil(t, secondRetryRun.Source.SourceEventSlug)
	require.NotEqual(t, firstRetryRun.Source.SourceEventSlug.String(), secondRetryRun.Source.SourceEventSlug.String())
	require.NotNil(t, secondRetryRun.Source.Schedule)
	require.Equal(t, triggerSlug, secondRetryRun.Source.Schedule.TriggerSlug)
	require.Equal(t, int64(1), secondRetryRun.Source.Schedule.TriggerRevision)

	completedAttempts := requireTriggerRetryAttempts(t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug)
	require.Len(t, completedAttempts, 2)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusFailed.String(), completedAttempts[0].status)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusSucceeded.String(), completedAttempts[1].status)
	require.True(t, completedAttempts[1].startedAt.Valid)
	require.True(t, completedAttempts[1].completedAt.Valid)
	require.Nil(t, completedAttempts[1].errorSummary)
	require.NotNil(t, completedAttempts[1].sourceEventSlug)
	require.Equal(t, secondRetryRun.Source.SourceEventSlug.String(), *completedAttempts[1].sourceEventSlug)

	visibleAttempts, err := triggerSvc.ListPipelineRunTriggerRetryAttempts(
		ctx,
		orgSlug,
		projectSlug,
		environmentSlug,
		slug.FromString(firstRetryRun.RunSlug),
	)
	require.NoError(t, err)
	require.Len(t, visibleAttempts, 2)
	require.Equal(t, slug.FromString(completedAttempts[0].attemptSlug), visibleAttempts[0].AttemptSlug)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusFailed, visibleAttempts[0].Status)
	require.Equal(t, slug.FromString(failedRun.RunSlug), visibleAttempts[0].RootRunSlug)
	require.Equal(t, slug.FromString(firstRetryRun.RunSlug), visibleAttempts[0].RunSlug)
	require.NotNil(t, visibleAttempts[0].SourceEventSlug)
	require.Equal(t, firstRetryRun.Source.SourceEventSlug.String(), visibleAttempts[0].SourceEventSlug.String())
	require.Equal(t, slug.FromString(completedAttempts[1].attemptSlug), visibleAttempts[1].AttemptSlug)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusSucceeded, visibleAttempts[1].Status)
	require.Equal(t, slug.FromString(secondRetryRun.RunSlug), visibleAttempts[1].RunSlug)
	require.NotNil(t, visibleAttempts[1].SourceEventSlug)
	require.Equal(t, secondRetryRun.Source.SourceEventSlug.String(), visibleAttempts[1].SourceEventSlug.String())

	t.Run("a retired fire or retry slug does not roll back other claims", func(t *testing.T) {
		ctx := t.Context()
		next := now.Add(24 * time.Hour)
		other := must.Slug(fmt.Sprintf("other-org-%d", unique))
		seedScheduleE2EProjectEnvironment(t, pool, stack, must.Slug(fmt.Sprintf("other-user-%d", unique)), other, projectSlug, environmentSlug)
		materializePipelines(t, ctx, store, other, projectSlug, scheduleE2EPipeline(pipelineSlug))
		_, err := pipelineSvc.Deploy(ctx, other, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
			SpecHash: *spec.CurrentVersionSpecHash,
		})
		require.NoError(t, err)
		_, err = triggerSvc.CreatePipelineTrigger(ctx, other, projectSlug, environmentSlug, trigger, model.SystemEventActor())
		require.NoError(t, err)
		for _, org := range []slug.Slug{orgSlug, other} {
			setScheduleTriggerTimes(t, pool, org, triggerSlug, next.Add(-time.Minute))
		}

		// A caller could have supplied either deterministic slug for an old
		// manual run. Retire different addresses in the two tenants.
		root := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: triggerSlug, ScheduledFireAt: next}.FireSlug()
		retry := root.String() + "-retry-2"
		for org, run := range map[slug.Slug]string{other: root.String(), orgSlug: retry} {
			var id int64
			require.NoError(t, pool.QueryRow(ctx, `
				INSERT INTO pipeline_runs(project_environment_id,project_id,api_version,pipeline_slug,
				    run_slug,source_environment_slug,status,duration_ms,step_slug,timeline)
				SELECT pe.id,p.id,'v1',$4,$5,e.slug,'queued',0,'','{}'
				FROM project_environments pe JOIN projects p ON p.id=pe.project_id
				JOIN organizations o ON o.id=p.organization_id
				JOIN environments e ON e.id=pe.environment_id
				WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3 RETURNING id`,
				org, projectSlug, environmentSlug, pipelineSlug, run).Scan(&id))
			_, err := pool.Exec(ctx, "DELETE FROM pipeline_runs WHERE id=$1", id)
			require.NoError(t, err)
		}
		dispatch, err := scheduleSvc.DispatchDueSchedules(ctx, next)
		require.NoError(t, err)
		require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 2, Claimed: 2, Enqueued: 1}, dispatch)
		blocked := requireScheduleFireCompletion(ctx, t, pool, other, projectSlug, environmentSlug, triggerSlug, 1, next)
		require.Equal(t, "failed", blocked.status)
		require.Nil(t, blocked.runSlug)
		require.NotNil(t, blocked.errorSummary)
		require.Equal(t, pipelineruns.ErrRunSlugReserved.Error(), *blocked.errorSummary)

		args := fireArgs
		args.ScheduledFireAt = next
		require.NoError(t, scheduleSvc.ExecuteClaimedScheduleFire(ctx, args))
		require.NoError(t, scheduleSvc.ExecuteClaimedScheduleFire(ctx, args))
		closed := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 1, next)
		require.Equal(t, "failed", closed.status)
		require.NotNil(t, closed.runSlug)
		require.Equal(t, root.String(), *closed.runSlug)
		decisions, err := triggerSvc.ListPipelineRunTriggerRetryAttempts(ctx, orgSlug, projectSlug, environmentSlug, root)
		require.NoError(t, err)
		require.Len(t, decisions, 1)
		require.Equal(t, model.PipelineTriggerRetryAttemptStatusSkipped, decisions[0].Status)
		require.NotNil(t, decisions[0].DecisionReason)
		require.Equal(t, "run_slug_reserved", *decisions[0].DecisionReason)
		require.Equal(t, 4, queryExecutor.Snapshot())
		dispatch, err = scheduleSvc.DispatchDueSchedules(ctx, next)
		require.NoError(t, err)
		require.Zero(t, dispatch.Enqueued)
		var count int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT count(*) FROM river_job WHERE
			    (queue=$1 AND args->>'organization_slug'=$2)
			    OR (queue=$3 AND args->>'retry_attempt_slug'=$4)
			    OR (args->>'organization_slug'=$5 AND args->>'finalize_only'='true')`,
			scheduleQueue, other, retryQueue, decisions[0].AttemptSlug, orgSlug).Scan(&count))
		require.Zero(t, count, "no orphan jobs or recurring finalizations")
	})

	t.Run("a retired queued retry closes the last admitted failure", func(t *testing.T) {
		ctx := t.Context()
		before := queryExecutor.Snapshot()
		next := now.Add(48 * time.Hour)
		setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, next.Add(-time.Minute))
		dispatch, err := scheduleSvc.DispatchDueSchedules(ctx, next)
		require.NoError(t, err)
		require.Equal(t, 1, dispatch.Enqueued)
		args := fireArgs
		args.ScheduledFireAt = next
		require.NoError(t, scheduleSvc.ExecuteClaimedScheduleFire(ctx, args))
		root := pipelineschedulesvc.ScheduleFireClaim{TriggerSlug: triggerSlug, ScheduledFireAt: next}.FireSlug()
		decisions, err := triggerSvc.ListPipelineRunTriggerRetryAttempts(ctx, orgSlug, projectSlug, environmentSlug, root)
		require.NoError(t, err)
		require.Len(t, decisions, 1)
		require.Equal(t, model.PipelineTriggerRetryAttemptStatusQueued, decisions[0].Status)
		job := jobs.PipelineTriggerRetryExecutionArgs{
			OrganizationSlug: orgSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug,
			RetryAttemptSlug: decisions[0].AttemptSlug, ScheduledAt: decisions[0].ScheduledAt,
		}
		var envID int64
		require.NoError(t, pool.QueryRow(ctx, `
			DELETE FROM pipeline_runs r USING projects p, organizations o
			WHERE r.project_id=p.id AND p.organization_id=o.id AND o.slug=$1 AND p.slug=$2
			    AND r.run_slug=$3 AND r.status='queued' RETURNING r.worker_job_id,r.project_environment_id`,
			orgSlug, projectSlug, decisions[0].RunSlug).Scan(&job.WorkerJobID, &envID))
		require.NoError(t, scheduleSvc.ExecuteTriggerRetryAttempt(ctx, job))
		require.NoError(t, scheduleSvc.ExecuteTriggerRetryAttempt(ctx, job))
		require.NoError(t, pipelinetriggers.NewRepository().ReconcileLogicalRunFinalizationsForSystem(ctx, pool))
		var status, lastRun, reason string
		require.NoError(t, pool.QueryRow(ctx, `SELECT status,final_attempt_run_slug,decision_reason
			FROM pipeline_run_logical_closures WHERE project_environment_id=$1 AND root_run_slug=$2`,
			envID, root).Scan(&status, &lastRun, &reason))
		require.Equal(t, "failed", status)
		require.Equal(t, root.String(), lastRun)
		require.Equal(t, "execution_not_admitted", reason)
		require.Equal(t, before+1, queryExecutor.Snapshot())
	})

	t.Run("long trigger names stay distinct alongside a retired fire", func(t *testing.T) {
		ctx := t.Context()
		next := now.Add(72 * time.Hour)
		setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, next.Add(-time.Minute))
		claim := pipelineschedulesvc.ScheduleFireClaim{
			OrgSlug: orgSlug, ProjectSlug: projectSlug, EnvironmentSlug: environmentSlug,
			TriggerSlug: triggerSlug, TriggerRevision: 1, ScheduledFireAt: next, ActualFireAt: next,
			MisfireResult: model.PipelineTriggerScheduleMisfireResultOnTime,
		}
		claimed, err := pipelinetriggers.NewRepository().ClaimScheduleFire(ctx, pool, claim)
		require.NoError(t, err)
		require.True(t, claimed.Claimed)
		var envID int64
		require.NoError(t, pool.QueryRow(ctx, `
			DELETE FROM pipeline_schedule_fires f USING project_environments pe,organizations o
			WHERE f.project_environment_id=pe.id AND pe.organization_id=o.id AND o.slug=$1
			    AND f.fire_slug=$2 RETURNING pe.id`, orgSlug, claimed.FireSlug).Scan(&envID))
		for _, suffix := range []string{"a", "b"} {
			sibling := trigger
			sibling.Slug = must.Slug(strings.Repeat("x", 99) + suffix)
			_, err := triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, sibling, model.SystemEventActor())
			require.NoError(t, err)
			setScheduleTriggerTimes(t, pool, orgSlug, sibling.Slug, next.Add(-time.Minute))
		}
		result, err := scheduleSvc.DispatchDueSchedules(ctx, next)
		require.NoError(t, err)
		require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 3, AlreadyClaimed: 1, Claimed: 2, Enqueued: 2}, result)
		var distinct int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT count(DISTINCT r.run_slug)
			FROM pipeline_schedule_fires f JOIN pipeline_runs r
				ON (r.project_environment_id,r.run_slug)=(f.project_environment_id,f.fire_slug)
			WHERE f.project_environment_id=$1 AND f.scheduled_fire_at=$2 AND f.fire_slug<>$3`,
			envID, next, claimed.FireSlug).Scan(&distinct))
		require.Equal(t, 2, distinct)
	})
}

func TestService_ExecuteClaimedScheduleFireSkipsFireAfterEnvironmentSoftDelete(t *testing.T) { // Schedule scanner intentionally crosses tenants and would see parallel schedule E2E fixtures.
	if testing.Short() {
		t.Skip("skipping real-Postgres scheduled pipeline dispatch E2E test in short mode")
	}

	ctx := context.Background()
	pool := openScheduleE2EPool(t)
	txm := postgres.NewTransactionManager(pool)
	eventsSvc := eventssvc.New(txm, events.New(), clock.New())
	eventProducer := eventtest.NewProducer(eventsSvc)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	pipelineSvc := newScheduleE2EPipelineService(t, pool, txm, store, eventProducer)
	triggerSvc := pipelinetriggersvc.New(false, txm, pipelinetriggers.NewRepository(), scheduleCompletionValidator{}, eventProducer, scheduleWebhookSecrets{})
	enqueueClient, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	unique := time.Now().UnixNano()
	scheduleQueue := fmt.Sprintf("%s_service_e2e_%d", jobs.PipelineScheduleQueue, unique)
	scheduleProducer, err := workerproducer.NewPipelineScheduleProducerForQueue(
		queue.NewEnqueuer(enqueueClient),
		scheduleQueue,
	)
	require.NoError(t, err)
	scheduleSvc := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineSvc, scheduleProducer, nil)
	stack := newScheduleE2EStack(pool, txm, eventProducer)

	orgSlug := must.Slug(fmt.Sprintf("schedule-soft-delete-org-%d", unique))
	userSlug := must.Slug(fmt.Sprintf("schedule-soft-delete-user-%d", unique))
	projectSlug := must.Slug("default")
	environmentSlug := must.Slug("scheduled")
	pipelineSlug := must.Slug("scheduled-users")
	triggerSlug := must.Slug("daily-users")
	now := time.Date(2026, time.June, 9, 8, 0, 0, 0, time.UTC)
	seedScheduleE2EProjectEnvironment(t, pool, stack, userSlug, orgSlug, projectSlug, environmentSlug)

	pipeline := scheduleE2EPipeline(pipelineSlug)
	materializePipelines(t, ctx, store, orgSlug, projectSlug, pipeline)
	spec, err := store.FindSpec(ctx, orgSlug, projectSlug, pipelineSlug)
	require.NoError(t, err)
	require.NotNil(t, spec.CurrentVersionSpecHash)
	_, err = pipelineSvc.Deploy(ctx, orgSlug, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
		SpecHash: *spec.CurrentVersionSpecHash,
	})
	require.NoError(t, err)

	_, err = triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, model.NewPipelineTrigger{
		Name:             "Daily users",
		Slug:             triggerSlug,
		Type:             model.PipelineTriggerTypeSchedule,
		Enabled:          true,
		PipelineSlug:     pipelineSlug,
		RuntimeInputKeys: []string{"customer_id"},
		VersionPolicy: model.PipelineTriggerVersionPolicy{
			Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed,
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled:         false,
			MaxAttempts:     1,
			BackoffStrategy: model.PipelineTriggerBackoffStrategyNone,
		},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{
			Cron:          "0 8 * * *",
			Timezone:      "UTC",
			MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip,
		},
	}, model.SystemEventActor())
	require.NoError(t, err)

	setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, now.Add(-time.Minute))
	result, err := scheduleSvc.DispatchDueSchedules(ctx, now)
	require.NoError(t, err)
	require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 1, Claimed: 1, Enqueued: 1}, result)
	executionArgs := jobs.PipelineScheduleFireExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		TriggerSlug:      triggerSlug,
		TriggerRevision:  1,
		ScheduledFireAt:  now,
	}

	softDeleteScheduleE2EProjectEnvironment(t, pool, orgSlug, projectSlug, environmentSlug)

	err = scheduleSvc.ExecuteClaimedScheduleFire(ctx, executionArgs)
	require.NoError(t, err)
	completion := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 1, now)
	require.Equal(t, "claimed", completion.status)
	require.Nil(t, completion.runSlug)
	require.Nil(t, completion.sourceEventSlug)
	require.Nil(t, completion.errorSummary)

	err = scheduleSvc.ExecuteClaimedScheduleFire(ctx, executionArgs)
	require.NoError(t, err)
	afterRetry := requireScheduleFireCompletion(ctx, t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug, 1, now)
	require.Equal(t, completion.status, afterRetry.status)
	require.Equal(t, completion.runSlug, afterRetry.runSlug)
	require.Equal(t, completion.sourceEventSlug, afterRetry.sourceEventSlug)
	require.Equal(t, completion.errorSummary, afterRetry.errorSummary)
}

func TestService_ExecuteClaimedScheduleFireHonorsPinnedVersionPolicy(t *testing.T) { // Schedule scanner intentionally crosses tenants and would see parallel schedule E2E fixtures.
	if testing.Short() {
		t.Skip("skipping real-Postgres scheduled pipeline dispatch E2E test in short mode")
	}

	ctx := context.Background()
	pool := openScheduleE2EPool(t)
	txm := postgres.NewTransactionManager(pool)
	eventsSvc := eventssvc.New(txm, events.New(), clock.New())
	eventProducer := eventtest.NewProducer(eventsSvc)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	pipelineSvc := newScheduleE2EPipelineService(t, pool, txm, store, eventProducer)
	triggerSvc := pipelinetriggersvc.New(false, txm, pipelinetriggers.NewRepository(), scheduleCompletionValidator{}, eventProducer, scheduleWebhookSecrets{})
	enqueueClient, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	unique := time.Now().UnixNano()
	scheduleQueue := fmt.Sprintf("%s_service_e2e_%d", jobs.PipelineScheduleQueue, unique)
	scheduleProducer, err := workerproducer.NewPipelineScheduleProducerForQueue(
		queue.NewEnqueuer(enqueueClient),
		scheduleQueue,
	)
	require.NoError(t, err)
	scheduleSvc := pipelineschedulesvc.New(txm, pipelinetriggers.NewRepository(), pipelineSvc, scheduleProducer, nil)
	stack := newScheduleE2EStack(pool, txm, eventProducer)

	orgSlug := must.Slug(fmt.Sprintf("schedule-pinned-org-%d", unique))
	userSlug := must.Slug(fmt.Sprintf("schedule-pinned-user-%d", unique))
	projectSlug := must.Slug("default")
	environmentSlug := must.Slug("scheduled")
	pipelineSlug := must.Slug("scheduled-users")
	triggerSlug := must.Slug("daily-users")
	now := time.Date(2026, time.June, 10, 7, 0, 0, 0, time.UTC)
	seedScheduleE2EProjectEnvironment(t, pool, stack, userSlug, orgSlug, projectSlug, environmentSlug)

	pipelineV1 := scheduleE2EPipeline(pipelineSlug)
	materializePipelines(t, ctx, store, orgSlug, projectSlug, pipelineV1)
	specV1, err := store.FindSpec(ctx, orgSlug, projectSlug, pipelineSlug)
	require.NoError(t, err)
	require.NotNil(t, specV1.CurrentVersionSpecHash)
	pinnedHash := *specV1.CurrentVersionSpecHash
	_, err = pipelineSvc.Deploy(ctx, orgSlug, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
		SpecHash: pinnedHash,
	})
	require.NoError(t, err)

	_, err = triggerSvc.CreatePipelineTrigger(ctx, orgSlug, projectSlug, environmentSlug, model.NewPipelineTrigger{
		Name:             "Daily users",
		Slug:             triggerSlug,
		Type:             model.PipelineTriggerTypeSchedule,
		Enabled:          true,
		PipelineSlug:     pipelineSlug,
		RuntimeInputKeys: []string{"customer_id"},
		VersionPolicy: model.PipelineTriggerVersionPolicy{
			Mode:              model.PipelineTriggerVersionPolicyModePinned,
			PinnedVersionHash: &pinnedHash,
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled:         false,
			MaxAttempts:     1,
			BackoffStrategy: model.PipelineTriggerBackoffStrategyNone,
		},
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{
			Cron:          "0 7 * * *",
			Timezone:      "UTC",
			MisfirePolicy: model.PipelineTriggerScheduleMisfirePolicySkip,
		},
	}, model.SystemEventActor())
	require.NoError(t, err)

	pipelineV2 := scheduleE2EPipeline(pipelineSlug)
	pipelineV2.Metadata.Name = "Scheduled Users V2"
	materializePipelines(t, ctx, store, orgSlug, projectSlug, pipelineV2)
	specV2, err := store.FindSpec(ctx, orgSlug, projectSlug, pipelineSlug)
	require.NoError(t, err)
	require.NotNil(t, specV2.CurrentVersionSpecHash)
	require.NotEqual(t, pinnedHash, *specV2.CurrentVersionSpecHash)
	_, err = pipelineSvc.Deploy(ctx, orgSlug, projectSlug, environmentSlug, pipelineSlug, model.SystemEventActor(), pipelinesvc.DeployPipelineRequest{
		SpecHash: *specV2.CurrentVersionSpecHash,
	})
	require.NoError(t, err)

	setScheduleTriggerTimes(t, pool, orgSlug, triggerSlug, now.Add(-time.Minute))
	result, err := scheduleSvc.DispatchDueSchedules(ctx, now)
	require.NoError(t, err)
	require.Equal(t, pipelineschedulesvc.DispatchResult{Scanned: 1, Claimed: 1, Enqueued: 1}, result)

	err = scheduleSvc.ExecuteClaimedScheduleFire(ctx, jobs.PipelineScheduleFireExecutionArgs{
		OrganizationSlug: orgSlug,
		ProjectSlug:      projectSlug,
		EnvironmentSlug:  environmentSlug,
		TriggerSlug:      triggerSlug,
		TriggerRevision:  1,
		ScheduledFireAt:  now,
	})
	require.NoError(t, err)

	runs, err := pipelineSvc.ListRuns(ctx, orgSlug, projectSlug, environmentSlug, nil, model.ListRequest{Limit: 10})
	require.NoError(t, err)
	require.Len(t, runs.Items, 1)
	require.Equal(t, pinnedHash, runs.Items[0].PipelineVersionSpecHash)
	require.NotEqual(t, *specV2.CurrentVersionSpecHash, runs.Items[0].PipelineVersionSpecHash)
}

func softDeleteScheduleE2EProjectEnvironment(
	t *testing.T,
	pool *pgxpool.Pool,
	orgSlug, projectSlug, environmentSlug slug.Slug,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tag, err := pool.Exec(ctx, `
		UPDATE project_environments pe
		SET deleted_at = NOW(), delete_reason = 'schedule execution regression', updated_at = NOW()
		FROM projects p, organizations o, environments e
		WHERE pe.project_id = p.id
		  AND p.organization_id = o.id
		  AND pe.environment_id = e.id
		  AND e.organization_id = o.id
		  AND o.slug = $1
		  AND p.slug = $2
		  AND e.slug = $3`,
		orgSlug.String(),
		projectSlug.String(),
		environmentSlug.String(),
	)
	require.NoError(t, err)
	require.Equal(t, int64(1), tag.RowsAffected())

	tag, err = pool.Exec(ctx, `
		UPDATE environments e
		SET deleted_at = NOW(), delete_reason = 'schedule execution regression', updated_at = NOW()
		FROM organizations o
		WHERE e.organization_id = o.id
		  AND o.slug = $1
		  AND e.slug = $2`,
		orgSlug.String(),
		environmentSlug.String(),
	)
	require.NoError(t, err)
	require.Equal(t, int64(1), tag.RowsAffected())
}

func requireScheduleFireExecutionJobInQueue(
	t *testing.T,
	pool *pgxpool.Pool,
	queueName string,
	args jobs.PipelineScheduleFireExecutionArgs,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	argsJSON, err := json.Marshal(args)
	require.NoError(t, err)
	var count int
	err = pool.QueryRow(
		ctx,
		`SELECT count(*) FROM river_job WHERE queue = $1 AND kind = $2 AND args @> $3::jsonb`,
		queueName,
		args.Kind(),
		string(argsJSON),
	).Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func requireTriggerRetryExecutionJob(
	t *testing.T,
	pool *pgxpool.Pool,
	queueName string,
	args jobs.PipelineTriggerRetryExecutionArgs,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	argsJSON, err := json.Marshal(args)
	require.NoError(t, err)
	var count int
	err = pool.QueryRow(
		ctx,
		`SELECT count(*) FROM river_job WHERE queue = $1 AND kind = $2 AND args @> $3::jsonb`,
		queueName,
		args.Kind(),
		string(argsJSON),
	).Scan(&count)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

type scheduleFireCompletionRow struct {
	status          string
	runSlug         *string
	sourceEventSlug *string
	errorSummary    *string
}

type triggerRetryAttemptRow struct {
	attemptSlug                   string
	status                        string
	decisionReason                *string
	pipelineSlug                  string
	pipelineVersionSpecHash       string
	runtimeInputKeys              []string
	retryEnabled                  bool
	retryMaxAttempts              int32
	retryBackoffStrategy          string
	retryInitialDelaySeconds      int32
	retryMaxDelaySeconds          int32
	retryJitter                   bool
	retryableFailureKinds         []string
	sourceType                    string
	sourceEntrypoint              string
	sourceActorType               string
	sourceEventSlug               *string
	sourceParameterKeys           []string
	sourceScheduleTriggerSlug     *string
	sourceScheduleTriggerRevision *int64
	sourceScheduleCron            *string
	sourceScheduleTimezone        *string
	rootRunSlug                   string
	retryOfRunSlug                string
	runSlug                       string
	attemptNumber                 int32
	failureKind                   *string
	scheduledAt                   time.Time
	enqueuedAt                    pgtype.Timestamptz
	startedAt                     pgtype.Timestamptz
	completedAt                   pgtype.Timestamptz
	errorSummary                  *string
}

func requireScheduleFireCompletion(
	ctx context.Context,
	t *testing.T,
	pool *pgxpool.Pool,
	orgSlug, projectSlug, environmentSlug, triggerSlug slug.Slug,
	triggerRevision int64,
	scheduledFireAt time.Time,
) scheduleFireCompletionRow {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var row scheduleFireCompletionRow
	err := pool.QueryRow(
		ctx,
		`SELECT psf.status, psf.run_slug, psf.source_event_slug, psf.error_summary
		 FROM pipeline_schedule_fires psf
		 JOIN pipeline_triggers pt ON pt.id = psf.pipeline_trigger_id
		 JOIN project_environments pe ON pe.id = psf.project_environment_id
		 JOIN projects p ON p.id = pe.project_id
		 JOIN organizations o ON o.id = p.organization_id
		 JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
		 WHERE o.slug = $1
		   AND p.slug = $2
		   AND e.slug = $3
		   AND pt.slug = $4
		   AND psf.trigger_revision = $5
		   AND psf.scheduled_fire_at = $6`,
		orgSlug.String(),
		projectSlug.String(),
		environmentSlug.String(),
		triggerSlug.String(),
		triggerRevision,
		scheduledFireAt,
	).Scan(&row.status, &row.runSlug, &row.sourceEventSlug, &row.errorSummary)
	require.NoError(t, err)
	return row
}

func requireTriggerRetryAttempt(
	t *testing.T,
	pool *pgxpool.Pool,
	orgSlug, projectSlug, environmentSlug, triggerSlug slug.Slug,
) triggerRetryAttemptRow {
	t.Helper()

	attempts := requireTriggerRetryAttempts(t, pool, orgSlug, projectSlug, environmentSlug, triggerSlug)
	require.NotEmpty(t, attempts)
	return attempts[len(attempts)-1]
}

func requireTriggerRetryAttempts(
	t *testing.T,
	pool *pgxpool.Pool,
	orgSlug, projectSlug, environmentSlug, triggerSlug slug.Slug,
) []triggerRetryAttemptRow {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := pool.Query(
		ctx,
		`SELECT
			ptra.attempt_slug,
			ptra.status,
			ptra.decision_reason,
			ptra.pipeline_slug,
			ptra.pipeline_version_spec_hash,
			ptra.runtime_input_keys,
			ptra.retry_enabled,
			ptra.retry_max_attempts,
			ptra.retry_backoff_strategy,
			ptra.retry_initial_delay_seconds,
			ptra.retry_max_delay_seconds,
			ptra.retry_jitter,
			ptra.retryable_failure_kinds,
			ptra.source_type,
			ptra.source_entrypoint,
			ptra.source_actor_type,
			ptra.source_event_slug,
			ptra.source_parameter_keys,
			ptra.source_schedule_trigger_slug,
			ptra.source_schedule_trigger_revision,
			ptra.source_schedule_cron,
			ptra.source_schedule_timezone,
			ptra.root_run_slug,
			ptra.retry_of_run_slug,
			ptra.run_slug,
			ptra.attempt_number,
			ptra.failure_kind,
			ptra.scheduled_at,
			ptra.enqueued_at,
			ptra.started_at,
			ptra.completed_at,
			ptra.error_summary
		 FROM pipeline_trigger_retry_attempts ptra
		 JOIN pipeline_triggers pt ON pt.id = ptra.pipeline_trigger_id
		 JOIN project_environments pe ON pe.id = ptra.project_environment_id
		 JOIN projects p ON p.id = pe.project_id
		 JOIN organizations o ON o.id = p.organization_id
		 JOIN environments e ON e.id = pe.environment_id AND e.organization_id = o.id
		 WHERE o.slug = $1
		   AND p.slug = $2
		   AND e.slug = $3
		   AND pt.slug = $4
		 ORDER BY ptra.attempt_number ASC`,
		orgSlug.String(),
		projectSlug.String(),
		environmentSlug.String(),
		triggerSlug.String(),
	)
	require.NoError(t, err)
	defer rows.Close()

	var attempts []triggerRetryAttemptRow
	for rows.Next() {
		attempt, scanErr := scanTriggerRetryAttempt(rows)
		require.NoError(t, scanErr)
		attempts = append(attempts, attempt)
	}
	require.NoError(t, rows.Err())
	return attempts
}

type triggerRetryAttemptScanner interface {
	Scan(dest ...any) error
}

func scanTriggerRetryAttempt(scanner triggerRetryAttemptScanner) (triggerRetryAttemptRow, error) {
	var row triggerRetryAttemptRow
	err := scanner.Scan(
		&row.attemptSlug,
		&row.status,
		&row.decisionReason,
		&row.pipelineSlug,
		&row.pipelineVersionSpecHash,
		&row.runtimeInputKeys,
		&row.retryEnabled,
		&row.retryMaxAttempts,
		&row.retryBackoffStrategy,
		&row.retryInitialDelaySeconds,
		&row.retryMaxDelaySeconds,
		&row.retryJitter,
		&row.retryableFailureKinds,
		&row.sourceType,
		&row.sourceEntrypoint,
		&row.sourceActorType,
		&row.sourceEventSlug,
		&row.sourceParameterKeys,
		&row.sourceScheduleTriggerSlug,
		&row.sourceScheduleTriggerRevision,
		&row.sourceScheduleCron,
		&row.sourceScheduleTimezone,
		&row.rootRunSlug,
		&row.retryOfRunSlug,
		&row.runSlug,
		&row.attemptNumber,
		&row.failureKind,
		&row.scheduledAt,
		&row.enqueuedAt,
		&row.startedAt,
		&row.completedAt,
		&row.errorSummary,
	)
	return row, err
}

func requirePipelineRunBySlug(
	t *testing.T,
	runs []*pipelinesvc.PipelineRunMetadata,
	runSlug string,
) *pipelinesvc.PipelineRunMetadata {
	t.Helper()

	for _, run := range runs {
		if run.RunSlug == runSlug {
			return run
		}
	}
	require.Failf(t, "pipeline run not found", "run_slug=%s", runSlug)
	return nil
}

func setScheduleTriggerTimes(t *testing.T, pool *pgxpool.Pool, orgSlug, triggerSlug slug.Slug, at time.Time) {
	t.Helper()
	tag, err := pool.Exec(t.Context(), `
		UPDATE pipeline_triggers pt SET created_at = $3, updated_at = $3
		FROM projects p JOIN organizations o ON o.id = p.organization_id
		WHERE pt.project_id = p.id AND o.slug = $1 AND pt.slug = $2`, orgSlug, triggerSlug, at)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
}

func openScheduleE2EPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	connString := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if connString == "" {
		t.Skip("skipping real-Postgres scheduled dispatch E2E test: DATABASE_URL is not set")
	}

	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		t.Fatalf("required real-Postgres scheduled dispatch E2E test: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("required real-Postgres scheduled dispatch E2E test: %v", err)
	}

	cleanupScheduleE2EFixtures(t, pool)
	t.Cleanup(pool.Close)
	return pool
}

// cleanupScheduleE2EFixtures removes schedule-service test data left by aborted
// runs so the cross-tenant schedule scanner sees only the current test fixture.
func cleanupScheduleE2EFixtures(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := pool.Exec(ctx, `DELETE FROM project_environments WHERE organization_id IN (SELECT id FROM organizations WHERE slug LIKE 'schedule-dispatch-org-%'
		   OR slug LIKE 'schedule-retry-org-%'
		   OR slug LIKE 'schedule-soft-delete-org-%'
		   OR slug LIKE 'schedule-pinned-org-%'
		   OR slug LIKE 'schedule-update-org-%')`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		DELETE FROM organizations
		WHERE slug LIKE 'schedule-dispatch-org-%'
		   OR slug LIKE 'schedule-retry-org-%'
		   OR slug LIKE 'schedule-soft-delete-org-%'
		   OR slug LIKE 'schedule-pinned-org-%'
		   OR slug LIKE 'schedule-update-org-%'`)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
		DELETE FROM users
		WHERE slug LIKE 'schedule-dispatch-user-%'
		   OR slug LIKE 'schedule-retry-user-%'
		   OR slug LIKE 'schedule-soft-delete-user-%'
		   OR slug LIKE 'schedule-pinned-user-%'
		   OR slug LIKE 'schedule-update-user-%'`)
	require.NoError(t, err)
}

func seedScheduleE2EProjectEnvironment(
	t *testing.T,
	pool *pgxpool.Pool,
	stack scheduleE2EStack,
	userSlug,
	orgSlug, projectSlug, environmentSlug slug.Slug,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	user, err := stack.users.CreateUser(ctx, model.NewUser{
		FullName: "Schedule Dispatch Owner",
		Email:    userSlug.String() + "@example.test",
		Password: "core-service-fixture-passphrase",
		Role:     model.RoleSuperAdmin,
		Locale:   "en",
	})
	require.NoError(t, err)

	_, err = stack.organizations.CreateOrganization(ctx, user.Slug, model.UserEventActor(user.Slug), model.NewOrganization{
		Name: "Schedule Dispatch Org",
		Slug: orgSlug,
	})
	require.NoError(t, err)

	_, err = stack.projects.CreateProject(ctx, orgSlug, model.NewProject{
		Name: "Default Project",
		Slug: projectSlug,
	}, model.UserEventActor(user.Slug))
	require.NoError(t, err)

	_, err = stack.environments.CreateEnvironment(ctx, orgSlug, model.NewEnvironment{
		Name:  "Scheduled",
		Slug:  environmentSlug,
		Color: model.EnvironmentColorPurple,
	}, model.UserEventActor(user.Slug))
	require.NoError(t, err)

	_, err = stack.environments.EnableProjectEnvironment(
		ctx,
		orgSlug,
		projectSlug,
		environmentSlug,
		model.EnableProjectEnvironment{},
		model.UserEventActor(user.Slug),
	)
	require.NoError(t, err)

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()

		_, cleanupErr := pool.Exec(cleanupCtx, `DELETE FROM project_environments WHERE organization_id = (SELECT id FROM organizations WHERE slug = $1)`, orgSlug)
		require.NoError(t, cleanupErr)
		_, cleanupErr = pool.Exec(cleanupCtx, `DELETE FROM organizations WHERE slug = $1`, orgSlug)
		require.NoError(t, cleanupErr)

		_, cleanupErr = pool.Exec(cleanupCtx, `DELETE FROM users WHERE slug = $1`, user.Slug)
		require.NoError(t, cleanupErr)
	})
}

type scheduleE2EStack struct {
	organizations orgsvc.Service
	environments  environmentssvc.Service
	projects      projectssvc.Service
	users         userssvc.UsersService
}

func newScheduleE2EStack(
	pool *pgxpool.Pool,
	txm postgres.TransactionManager,
	eventProducer workerproducer.EventProducer,
) scheduleE2EStack {
	memberInvitationsRepo := memberinvitations.NewRepository()
	membersRepo := members.NewRepository()
	organizationsRepo := organizations.NewRepository()
	usersSvc := userssvc.New(
		txm,
		&testutil.FakeHasher{},
		users.NewRepository(),
		&testutil.FakeEmailProducer{},
		eventProducer,
		"https://frontend.example.test",
	)
	rolesSvc := rolessvc.New(txm, roles.NewRepository(), permissions.NewRepository(), eventProducer)
	membersSvc := memberssvc.New(
		txm,
		membersRepo,
		memberInvitationsRepo,
		organizationsRepo,
		rolesSvc,
		usersSvc,
		&testutil.FakeEmailProducer{},
		eventProducer,
		"https://frontend.example.test",
		clock.New(),
	)
	environmentsRepo := environments.NewRepository()
	environmentsSvc := environmentssvc.New(txm, environmentsRepo, eventProducer)

	return scheduleE2EStack{
		organizations: orgsvc.New(
			txm,
			organizationsRepo,
			environmentsSvc,
			membersSvc,
			rolesSvc,
			eventProducer,
			admissionsvc.New(txm, organizationsRepo),
		),
		environments: environmentsSvc,
		projects: projectssvc.New(
			txm,
			projects.NewRepository(),
			organizations.NewRepository(),
			environmentsRepo,
			nil,
			nil,
			nil,
			nil,
			eventProducer,
		),
		users: usersSvc,
	}
}

func scheduleE2EPipeline(pipelineSlug slug.Slug) *pipelinespec.Pipeline {
	return &pipelinespec.Pipeline{
		Metadata: pipelinespec.Metadata{
			Slug: pipelineSlug,
			Name: "Scheduled Users",
		},
		Steps: []pipelinespec.Step{{
			Kind: "query",
			Slug: must.Slug("fetch-users"),
			Query: &pipelinespec.QueryRef{
				DataSourceSlug: must.Slug("warehouse"),
				OperationType:  "sql",
				OperationRef:   must.Slug("list-users"),
			},
		}},
	}
}

func newScheduleE2EPipelineService(
	t *testing.T,
	pool *pgxpool.Pool,
	txm postgres.TransactionManager,
	store pipelinesvc.PipelineStore,
	eventProducer workerproducer.EventProducer,
) pipelinesvc.Service {
	t.Helper()

	return newScheduleE2EPipelineServiceWithQueryExecutor(
		t,
		pool,
		txm,
		store,
		eventProducer,
		&scheduleE2EQueryExecutor{},
		&fakes.DataSourceService{},
		noopScheduleE2EPipelineRuntimeResolver{},
		newTestProofLinks(),
	)
}

type scheduleE2EQueryExecutorPort interface {
	FindBySlug(context.Context, slug.Slug, slug.Slug, slug.Slug) (*queriessvc.Query, error)
	Execute(
		context.Context,
		slug.Slug,
		slug.Slug,
		slug.Slug,
		model.EventActor,
		map[string]any,
		...queriessvc.ExecuteOption,
	) (*result.ExecutionResult, error)
	GetExpectedInputContract(context.Context, slug.Slug, slug.Slug, slug.Slug) (*payload.Contract, error)
	ExecuteInline(context.Context, slug.Slug, slug.Slug, map[string]any, map[string]any) (*result.ExecutionResult, error)
}

func newScheduleE2EPipelineServiceWithQueryExecutor(
	t *testing.T,
	pool *pgxpool.Pool,
	txm postgres.TransactionManager,
	store pipelinesvc.PipelineStore,
	eventProducer workerproducer.EventProducer,
	queryExecutor scheduleE2EQueryExecutorPort,
	sources datasourcessvc.Service,
	resolver noopScheduleE2EPipelineRuntimeResolver,
	proofLinks proofreceipts.LifecycleRepository,
) pipelinesvc.Service {
	t.Helper()

	sinkEffectLedger, err := pipelinesvc.NewSinkEffectLedger(txm, pipelinesinkeffects.New())
	require.NoError(t, err)

	svc, err := pipelinesvc.New(compiledplans.NewRepository(), deploymentresolutions.NewRepository(),
		store,
		pool,
		txm,
		pipelineruns.New(), incrementalcheckpoints.New(),
		pipelineruntime.NewRunStore(txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New()),
		driftimpact.New(),
		queryExecutor,
		allowAuthorizationService{},
		&fakes.AdmissionService{},
		sources,
		&fakes.ProjectsService{},
		scheduleE2EGitSourceResolver{},
		clock.New(),
		noopScheduleE2EPipelineRunProducer{},
		noopScheduleE2EPipelineGitProducer{},
		eventProducer,
		resolver,
		sinkEffectLedger,
		proofLinks,
		testutil.FakeRunSucceededNotifier{})
	require.NoError(t, err)
	return svc
}

type scheduleE2EQueryExecutor struct {
	mu             sync.Mutex
	beforeExecute  func(context.Context) error
	executeCalls   int
	executeResults []scheduleE2EExecuteResult
}

type scheduleE2EExecuteResult struct {
	result *result.ExecutionResult
	err    error
}

func (*scheduleE2EQueryExecutor) FindBySlug(context.Context, slug.Slug, slug.Slug, slug.Slug) (*queriessvc.Query, error) {
	return nil, xerror.Unexpected().Detail("saved Workspace operations are not used by scheduler tests")
}

func (e *scheduleE2EQueryExecutor) Execute(
	ctx context.Context,
	_ slug.Slug,
	_ slug.Slug,
	_ slug.Slug,
	_ model.EventActor,
	_ map[string]any,
	_ ...queriessvc.ExecuteOption,
) (*result.ExecutionResult, error) {
	return e.executeQuery(ctx)
}

func (e *scheduleE2EQueryExecutor) executeQuery(ctx context.Context) (*result.ExecutionResult, error) {
	e.mu.Lock()
	beforeExecute := e.beforeExecute
	e.mu.Unlock()
	if beforeExecute != nil {
		if err := beforeExecute(ctx); err != nil {
			return nil, err
		}
	}
	e.mu.Lock()
	e.executeCalls++
	var response scheduleE2EExecuteResult
	if len(e.executeResults) > 0 {
		response = e.executeResults[0]
		e.executeResults = e.executeResults[1:]
	}
	e.mu.Unlock()

	if response.result != nil || response.err != nil {
		return response.result, response.err
	}
	return &result.ExecutionResult{}, nil
}

func (e *scheduleE2EQueryExecutor) Snapshot() int {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.executeCalls
}

func (*scheduleE2EQueryExecutor) GetExpectedInputContract(
	context.Context,
	slug.Slug,
	slug.Slug,
	slug.Slug,
) (*payload.Contract, error) {
	return &payload.Contract{}, nil
}

func (e *scheduleE2EQueryExecutor) ExecuteInline(
	ctx context.Context,
	_ slug.Slug,
	_ slug.Slug,
	_ map[string]any,
	_ map[string]any,
) (*result.ExecutionResult, error) {
	if authorization.HasQueuedPublication(ctx) {
		return e.executeQuery(ctx)
	}
	return &result.ExecutionResult{}, nil
}

func (e *scheduleE2EQueryExecutor) ExecuteSnapshot(ctx context.Context, _, _ slug.Slug, _ contractplan.OperationContent, _ map[string]any, _ *pipelinerun.IncrementalCheckpointInput) (*result.ExecutionResult, *pipelinerun.IncrementalCheckpointObservation, error) {
	_, err := e.executeQuery(ctx)
	if err != nil {
		return nil, nil, err
	}
	output := result.NewSQLResult("postgres", &result.SQLResult{
		ColumnNames: []string{"id"}, Rows: []map[string]any{{"id": 1}}, RowCount: 1,
	}, 0, nil)
	return output, nil, nil
}

type scheduleE2EGitSourceResolver struct{}

func (scheduleE2EGitSourceResolver) Resolve(
	context.Context,
	slug.Slug,
	pipelinegit.SourceRequest,
) (*pipelinegit.Source, error) {
	return &pipelinegit.Source{}, nil
}

type noopScheduleE2EPipelineRuntimeResolver struct {
	resolutions []model.ResolvedPipelineDataSourceRef
}

func (r noopScheduleE2EPipelineRuntimeResolver) ResolvePipelineDataSourceRefs(
	_ context.Context,
	_, _, _ slug.Slug,
	pipeline *pipelinespec.Pipeline,
) (*datasourcerefssvc.ResolvedPipeline, error) {
	return &datasourcerefssvc.ResolvedPipeline{Pipeline: pipeline, Resolutions: r.resolutions}, nil
}

func (noopScheduleE2EPipelineRuntimeResolver) PreviewPipelineDataSourceRefs(_ context.Context, _, _, _ slug.Slug, _, pipeline *pipelinespec.Pipeline, _ bool, _ *slug.Slug) (*datasourcerefssvc.ResolvedPipeline, error) {
	return &datasourcerefssvc.ResolvedPipeline{Pipeline: pipeline}, nil
}

func (noopScheduleE2EPipelineRuntimeResolver) ApplyReviewedRefExpansions(context.Context, slug.Slug, slug.Slug, slug.Slug, []datasourcerefssvc.ReviewedRefExpansion, model.EventActor) (*datasourcerefssvc.PipelineDataSourceRefSyncResult, error) {
	return &datasourcerefssvc.PipelineDataSourceRefSyncResult{}, nil
}

func (noopScheduleE2EPipelineRuntimeResolver) SyncPipelineDataSourceRefs(
	context.Context,
	slug.Slug,
	slug.Slug,
	*pipelinespec.Pipeline,
	model.EventActor,
) (*datasourcerefssvc.PipelineDataSourceRefSyncResult, error) {
	return &datasourcerefssvc.PipelineDataSourceRefSyncResult{}, nil
}

func (noopScheduleE2EPipelineRuntimeResolver) ReconcilePipelineDataSourceRefs(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	pipeline *pipelinespec.Pipeline,
	actor model.EventActor,
) (*datasourcerefssvc.PipelineDataSourceRefSyncResult, error) {
	return noopScheduleE2EPipelineRuntimeResolver{}.SyncPipelineDataSourceRefs(ctx, orgSlug, projectSlug, pipeline, actor)
}

func (noopScheduleE2EPipelineRuntimeResolver) DeleteDataSourceRefsForPipeline(
	context.Context,
	slug.Slug,
	slug.Slug,
	slug.Slug,
	model.EventActor,
) error {
	return nil
}

func (noopScheduleE2EPipelineRuntimeResolver) ResolveRuntimeSecrets(
	context.Context,
	slug.Slug,
	slug.Slug,
) ([]model.RuntimeSecretValue, error) {
	return nil, nil
}

type noopScheduleE2EPipelineGitProducer struct{}

type noopScheduleE2EPipelineRunProducer struct{}

func (noopScheduleE2EPipelineRunProducer) EnqueuePipelineRunExecution(
	context.Context,
	postgres.DBTX,
	jobs.PipelineRunExecutionArgs,
) (queue.QueuedJob, error) {
	return queue.QueuedJob{}, nil
}

func (noopScheduleE2EPipelineGitProducer) EnqueueWriteFile(
	context.Context,
	postgres.DBTX,
	slug.Slug,
	slug.Slug,
	slug.Slug,
	*string,
	string,
	[]byte,
	string,
	bool,
) (queue.QueuedJob, error) {
	return queue.QueuedJob{}, nil
}

func (noopScheduleE2EPipelineGitProducer) EnqueueDeleteFile(
	context.Context,
	postgres.DBTX,
	slug.Slug,
	slug.Slug,
	slug.Slug,
	*string,
	string,
	string,
) (queue.QueuedJob, error) {
	return queue.QueuedJob{}, nil
}

func (noopScheduleE2EPipelineGitProducer) EnqueuePublishProposal(
	context.Context,
	postgres.DBTX,
	jobs.PipelineGitPublishProposalArgs,
) (queue.QueuedJob, error) {
	return queue.QueuedJob{}, nil
}

func (noopScheduleE2EPipelineGitProducer) EnqueueRefreshProposal(
	context.Context,
	postgres.DBTX,
	jobs.PipelineGitRefreshProposalArgs,
) (queue.QueuedJob, error) {
	return queue.QueuedJob{}, nil
}

type scheduleCompletionValidator struct{}

func (scheduleCompletionValidator) ValidateCompletionExecutionContext(context.Context, slug.Slug, slug.Slug, slug.Slug, *model.PipelineCompletionSnapshot) error {
	return nil
}
