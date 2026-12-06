package pipelineschedulesvc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestStandingScheduleDoesNotUseNativeDispatch(t *testing.T) {
	now := time.Date(2026, 6, 9, 7, 0, 0, 0, time.UTC)
	native := newDueScheduleTrigger("acme", "prod", "daily-native", "sync-users", true, "0 9 * * *", "Europe/Warsaw", nil)
	standing := native
	standing.TriggerSlug, standing.StandingDelegated = "daily-standing", true
	repo := &recordingScheduleRepository{
		triggers:     []DueScheduleTrigger{standing, native},
		claimResults: []ScheduleFireClaimResult{{Claimed: true, FireSlug: "fire-native"}},
	}
	svc := New(testutil.FakeTransactionManager{Tx: &missingStandingGrant{}}, repo, &recordingPipelineExecutor{}, &recordingScheduleFireProducer{}, nil)

	result, err := svc.DispatchDueSchedules(t.Context(), now)
	require.NoError(t, err)
	require.Equal(t, DispatchResult{Scanned: 2, Claimed: 1, Enqueued: 1, SkippedStanding: 1}, result)
	require.Len(t, repo.claims, 1)
	require.Equal(t, native.TriggerSlug, repo.claims[0].TriggerSlug)
}

func TestStandingScheduleClosesRevokedFireWithoutNativeExecution(t *testing.T) {
	at := time.Date(2026, 6, 9, 7, 0, 0, 0, time.UTC)
	trigger := newDueScheduleTrigger("acme", "prod", "daily-standing", "sync-users", true, "0 7 * * *", "UTC", nil)
	trigger.StandingDelegated = true
	fire := ClaimedScheduleFire{
		Trigger: trigger, FireSlug: "fire-standing",
		Claim: ScheduleFireClaim{
			OrgSlug: trigger.OrgSlug, ProjectSlug: trigger.ProjectSlug, EnvironmentSlug: trigger.EnvironmentSlug,
			TriggerSlug: trigger.TriggerSlug, TriggerRevision: trigger.TriggerRevision, ScheduledFireAt: at,
		},
	}
	repo := &recordingScheduleRepository{claimedFires: []ClaimedScheduleFire{fire, fire}}
	executor := &recordingPipelineExecutor{}
	db := &missingStandingGrant{}
	svc := New(testutil.FakeTransactionManager{Tx: db}, repo, executor, &recordingScheduleFireProducer{}, nil)

	args := jobs.PipelineScheduleFireExecutionArgs{
		OrganizationSlug: trigger.OrgSlug, ProjectSlug: trigger.ProjectSlug, EnvironmentSlug: trigger.EnvironmentSlug,
		TriggerSlug: trigger.TriggerSlug, TriggerRevision: trigger.TriggerRevision, ScheduledFireAt: at, WorkerJobID: 1,
	}
	require.ErrorIs(t, svc.ExecuteClaimedScheduleFire(t.Context(), args), authorization.ErrQueuedDelegationDenied)
	require.Empty(t, executor.standingCanceled)
	require.Empty(t, repo.completions)

	db.ownsScheduleRun = true
	require.NoError(t, svc.ExecuteClaimedScheduleFire(t.Context(), args))
	require.Equal(t, []slug.Slug{fire.FireSlug}, executor.standingCanceled)
	require.Empty(t, executor.unadmittedFailures)
	require.Empty(t, executor.calls)
	require.Empty(t, executor.versionCalls)
	require.Len(t, repo.completions, 1)
	completion := repo.completions[0]
	require.Equal(t, scheduleFireStatusFailed, completion.Status)
	require.NotNil(t, completion.ErrorSummary)
	require.Equal(t, authorization.ErrQueuedAuthorityLost.Message(), *completion.ErrorSummary)
	require.Empty(t, repo.retryAttempts)
}

func TestStandingScheduleClosesRevokedRetryWithoutNativeExecution(t *testing.T) {
	attempt := TriggerRetryAttempt{
		OrgSlug: "acme", ProjectSlug: "default", EnvironmentSlug: "prod", TriggerSlug: "daily-standing", TriggerRevision: 2,
		PipelineSlug: "sync-users", AttemptSlug: "attempt-standing", RunSlug: "run-standing",
		Status: model.PipelineTriggerRetryAttemptStatusQueued, StandingDelegated: true,
	}
	repo := &recordingScheduleRepository{loadedRetryAttempts: []TriggerRetryAttempt{attempt, attempt}}
	executor := &recordingPipelineExecutor{}
	db := &missingStandingGrant{}
	svc := New(testutil.FakeTransactionManager{Tx: db}, repo, executor, &recordingScheduleFireProducer{}, nil)
	args := jobs.PipelineTriggerRetryExecutionArgs{
		OrganizationSlug: attempt.OrgSlug, ProjectSlug: attempt.ProjectSlug, EnvironmentSlug: attempt.EnvironmentSlug,
		RetryAttemptSlug: attempt.AttemptSlug, WorkerJobID: 1,
	}
	require.ErrorIs(t, svc.ExecuteTriggerRetryAttempt(t.Context(), args), authorization.ErrQueuedDelegationDenied)
	require.Empty(t, executor.standingCanceled)
	require.Empty(t, repo.completedRetryAttempts)
	require.Empty(t, repo.excludedRetryObligations)

	db.ownsScheduleRun = true
	require.NoError(t, svc.ExecuteTriggerRetryAttempt(t.Context(), args))
	require.Equal(t, []slug.Slug{attempt.RunSlug}, executor.standingCanceled)
	require.Empty(t, executor.versionCalls)
	require.Equal(t, []slug.Slug{attempt.AttemptSlug}, repo.excludedRetryObligations)
	require.Len(t, repo.completedRetryAttempts, 1)
	require.Equal(t, model.PipelineTriggerRetryAttemptStatusFailed, repo.completedRetryAttempts[0].status)
}

func TestStandingScheduleRecoversTerminalFireAndRetryWithoutDispatch(t *testing.T) {
	for _, status := range []string{"succeeded", "canceled", "failed"} {
		t.Run(status, func(t *testing.T) {
			trigger := newDueScheduleTrigger("acme", "prod", "daily-standing", "sync-users", true, "* * * * *", "UTC", nil)
			trigger.StandingDelegated = true
			fire := ClaimedScheduleFire{
				Trigger: trigger, FireSlug: "fire-standing", Resuming: true,
				Claim: ScheduleFireClaim{
					OrgSlug: trigger.OrgSlug, ProjectSlug: trigger.ProjectSlug, EnvironmentSlug: trigger.EnvironmentSlug,
					TriggerSlug: trigger.TriggerSlug, TriggerRevision: trigger.TriggerRevision,
				},
			}
			attempt := TriggerRetryAttempt{
				OrgSlug: trigger.OrgSlug, ProjectSlug: trigger.ProjectSlug, EnvironmentSlug: trigger.EnvironmentSlug,
				AttemptSlug: "attempt-standing", RunSlug: "run-standing", TriggerSlug: trigger.TriggerSlug, TriggerRevision: trigger.TriggerRevision,
				Status: model.PipelineTriggerRetryAttemptStatusRunning, StandingDelegated: true,
			}
			repo := &recordingScheduleRepository{claimedFires: []ClaimedScheduleFire{fire}, loadedRetryAttempts: []TriggerRetryAttempt{attempt}}
			executor := &recordingPipelineExecutor{}
			svc := New(testutil.FakeTransactionManager{}, repo, executor, &recordingScheduleFireProducer{}, nil)

			fireRun := &pipelinesvc.PipelineRunDetail{Metadata: pipelinesvc.PipelineRunMetadata{RunSlug: fire.FireSlug.String(), Status: status}}
			retryRun := &pipelinesvc.PipelineRunDetail{Metadata: pipelinesvc.PipelineRunMetadata{RunSlug: attempt.RunSlug.String(), Status: status}}
			if status == "failed" {
				fireRun.Timeline.Failure = &pipelinerun.FailureContext{OutcomeUncertain: true}
				retryRun.Timeline.Failure = &pipelinerun.FailureContext{OutcomeUncertain: true}
			}
			executor.responses = []pipelineExecuteResult{{run: fireRun}}
			require.NoError(t, svc.ExecuteClaimedScheduleFire(t.Context(), jobs.PipelineScheduleFireExecutionArgs{
				OrganizationSlug: trigger.OrgSlug, ProjectSlug: trigger.ProjectSlug, EnvironmentSlug: trigger.EnvironmentSlug,
				TriggerSlug: trigger.TriggerSlug, TriggerRevision: trigger.TriggerRevision, FinalizeOnly: true,
			}))
			executor.responses = []pipelineExecuteResult{{run: retryRun}}
			require.NoError(t, svc.ExecuteTriggerRetryAttempt(t.Context(), jobs.PipelineTriggerRetryExecutionArgs{
				OrganizationSlug: attempt.OrgSlug, ProjectSlug: attempt.ProjectSlug, EnvironmentSlug: attempt.EnvironmentSlug,
				RetryAttemptSlug: attempt.AttemptSlug, FinalizeOnly: true,
			}))

			require.Empty(t, executor.calls)
			require.Empty(t, executor.versionCalls)
			require.Empty(t, executor.standingCanceled)
			require.Empty(t, executor.unadmittedFailures)
			require.Empty(t, repo.retryAttempts)
			require.Len(t, repo.completions, 1)
			require.Len(t, repo.completedRetryAttempts, 1)
			switch status {
			case "canceled":
				require.Equal(t, scheduleFireStatusFailed, repo.completions[0].Status)
				require.Equal(t, model.PipelineTriggerRetryAttemptStatusFailed, repo.completedRetryAttempts[0].status)
				require.Equal(t, []slug.Slug{attempt.AttemptSlug}, repo.excludedRetryObligations)
			case "failed":
				require.Equal(t, scheduleFireStatusFailed, repo.completions[0].Status)
				require.Equal(t, model.PipelineTriggerRetryAttemptStatusFailed, repo.completedRetryAttempts[0].status)
				require.Empty(t, repo.excludedRetryObligations)
			default:
				require.Equal(t, scheduleFireStatusSucceeded, repo.completions[0].Status)
				require.Equal(t, model.PipelineTriggerRetryAttemptStatusSucceeded, repo.completedRetryAttempts[0].status)
				require.Empty(t, repo.excludedRetryObligations)
			}
		})
	}
}

type missingStandingGrant struct {
	fakeScheduleDBTX
	ownsScheduleRun bool
}

func (db *missingStandingGrant) QueryRow(_ context.Context, query string, _ ...any) pgx.Row {
	if strings.Contains(query, "HasOwnedStandingScheduleRun") {
		return scheduleRunOwnershipRow(db.ownsScheduleRun)
	}
	if strings.Contains(query, "FindOwnedStandingScheduleRetry") && db.ownsScheduleRun {
		return scheduleRetryOwnershipRow{}
	}
	return missingStandingGrantRow{}
}

type scheduleRunOwnershipRow bool

func (r scheduleRunOwnershipRow) Scan(dest ...any) error {
	*dest[0].(*bool) = bool(r)
	return nil
}

type scheduleRetryOwnershipRow struct{}

func (scheduleRetryOwnershipRow) Scan(dest ...any) error {
	*dest[0].(*pgtype.Int8) = pgtype.Int8{Int64: 1, Valid: true}
	*dest[1].(*pgtype.Int8) = pgtype.Int8{Int64: 1, Valid: true}
	*dest[2].(*pgtype.Text) = pgtype.Text{String: "sha256:" + strings.Repeat("a", 64), Valid: true}
	return nil
}

type missingStandingGrantRow struct{}

func (missingStandingGrantRow) Scan(...any) error {
	return pgx.ErrNoRows
}
