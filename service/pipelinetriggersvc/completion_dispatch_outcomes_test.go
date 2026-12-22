package pipelinetriggersvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type dispatchOutcomeStore struct {
	completionRetryRepository
	pending, finalizations, repairs                                    []pipelinetriggers.CompletionDispatchRef
	reconcileErr, completeErr, finalizationsErr, pendingErr, repairErr error
	fenceErr, listErr, recordErr, deferErr                             error
	deferred, refused                                                  []string
}

func (r *dispatchOutcomeStore) ReconcileLogicalRunFinalizationsForSystem(context.Context, postgres.DBTX) error {
	return r.reconcileErr
}

func (r *dispatchOutcomeStore) CompleteCompletionSnapshotsForSystem(context.Context, postgres.DBTX) error {
	return r.completeErr
}

func (r *dispatchOutcomeStore) ListCompletionRunFinalizationsForSystem(context.Context, postgres.DBTX) ([]pipelinetriggers.CompletionDispatchRef, error) {
	return r.finalizations, r.finalizationsErr
}

func (r *dispatchOutcomeStore) ListPendingCompletionsForSystem(context.Context, postgres.DBTX) ([]pipelinetriggers.CompletionDispatchRef, error) {
	return r.pending, r.pendingErr
}

func (r *dispatchOutcomeStore) ListCompletionRepairsForSystem(context.Context, postgres.DBTX) ([]pipelinetriggers.CompletionDispatchRef, error) {
	return r.repairs, r.repairErr
}

func (r *dispatchOutcomeStore) DeferCompletionRunFinalization(_ context.Context, _ postgres.DBTX, org slug.Slug, id int, run slug.Slug, reason string) error {
	ref := r.finalizations[0]
	if org != ref.OrgSlug || id != ref.ID || run != ref.FailedRunSlug {
		return xerror.New(xerror.KindUnavailable, "TEST_WRONG_FINALIZATION_DEFERRED", "wrong finalization deferred")
	}
	r.deferred = append(r.deferred, reason)
	return r.deferErr
}

func (r *dispatchOutcomeStore) DeferCompletionSnapshot(_ context.Context, _ postgres.DBTX, _ slug.Slug, _ int, reason string) error {
	r.deferred = append(r.deferred, reason)
	return r.deferErr
}

func (r *dispatchOutcomeStore) RefuseCompletionSnapshot(_ context.Context, _ postgres.DBTX, _ slug.Slug, _ int, reason string) error {
	r.refused = append(r.refused, reason)
	return nil
}

func (r *dispatchOutcomeStore) FenceCompletionRetryDecision(context.Context, postgres.DBTX, slug.Slug, int) (time.Time, error) {
	return r.evaluatedAt, r.fenceErr
}

func (r *dispatchOutcomeStore) ListTriggerRetryAttemptsForRun(ctx context.Context, db postgres.DBTX, org, project, env, run slug.Slug) ([]pipelinetriggers.TriggerRetryAttemptDiagnostic, error) {
	if r.listErr != nil {
		return nil, r.listErr
	}
	return r.completionRetryRepository.ListTriggerRetryAttemptsForRun(ctx, db, org, project, env, run)
}

func (r *dispatchOutcomeStore) RecordTriggerRetryAttempt(ctx context.Context, db postgres.DBTX, record pipelinetriggers.TriggerRetryAttemptRecord) (pipelinetriggers.TriggerRetryAttempt, error) {
	if r.recordErr != nil {
		return pipelinetriggers.TriggerRetryAttempt{}, r.recordErr
	}
	return r.completionRetryRepository.RecordTriggerRetryAttempt(ctx, db, record)
}

type dispatchOutcomeExecutor struct {
	completionRetryExecutor
	intakes int
	queued  []jobs.PipelineRunExecutionArgs
}

func (e *dispatchOutcomeExecutor) AcceptCompletionRun(context.Context, slug.Slug, slug.Slug, slug.Slug, *model.PipelineCompletionSnapshot) (jobs.PipelineRunExecutionArgs, error) {
	e.intakes++
	return jobs.PipelineRunExecutionArgs{}, e.intakeErr
}

func (e *dispatchOutcomeExecutor) GetRun(_ context.Context, _, _, _ slug.Slug, run string) (*pipelinesvc.PipelineRunDetail, error) {
	if detail := e.runs[run]; detail != nil {
		return detail, nil
	}
	return nil, ErrPipelineNotFound
}

func (e *dispatchOutcomeExecutor) ExecuteQueuedPipelineRun(_ context.Context, args jobs.PipelineRunExecutionArgs) error {
	e.queued = append(e.queued, args)
	return nil
}

func TestCompletionDispatchDiscoveryFailureStopsIntake(t *testing.T) {
	t.Parallel()
	failure := xerror.New(xerror.KindUnavailable, "TEST_DISCOVERY_UNAVAILABLE", "discovery unavailable")
	for name, repo := range map[string]*dispatchOutcomeStore{
		"reconcile":     {reconcileErr: failure},
		"complete":      {completeErr: failure},
		"finalizations": {finalizationsErr: failure},
		"pending":       {pendingErr: failure},
		"repairs":       {repairErr: failure},
	} {
		t.Run(name, func(t *testing.T) {
			repo.pending = []pipelinetriggers.CompletionDispatchRef{{ID: 1}}
			dispatcher := CompletionDispatcher{enabled: true, txm: testutil.FakeTransactionManager{}, repo: repo}
			require.ErrorIs(t, dispatcher.Dispatch(t.Context()), failure)
			require.Empty(t, repo.deferred)
			require.Empty(t, repo.refused)
		})
	}
}

func TestCompletionDispatchPendingDecision(t *testing.T) {
	t.Parallel()
	failure := xerror.New(xerror.KindUnavailable, "TEST_INTAKE_UNAVAILABLE", "intake unavailable")
	diagnostic := xerror.New(xerror.KindUnavailable, "TEST_DIAGNOSTIC_UNAVAILABLE", "diagnostic unavailable")
	for _, tc := range []struct {
		name, state         string
		intake, write, want error
		deferred, refused   []string
		calls               int
	}{
		{"already accepted", "accepted", nil, nil, nil, nil, nil, 0},
		{"capacity", "pending", admissionsvc.ErrAdmissionDenied, nil, nil, []string{"capacity_waiting"}, nil, 1},
		{"invalid", "pending", ErrInvalidPipelineTriggerInput, nil, ErrInvalidPipelineTriggerInput, nil, []string{"dispatch_failed"}, 1},
		{"transient", "pending", failure, diagnostic, failure, []string{"dispatch_retry_pending"}, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &dispatchOutcomeStore{pending: []pipelinetriggers.CompletionDispatchRef{{ID: 1}}, deferErr: tc.write}
			executor := &dispatchOutcomeExecutor{}
			executor.intakeErr = tc.intake
			dispatcher := CompletionDispatcher{enabled: true, txm: testutil.FakeTransactionManager{}, repo: repo, checker: completionRetryChecker{&model.PipelineCompletionSnapshot{State: tc.state}}, executor: executor}
			err := dispatcher.Dispatch(t.Context())
			require.ErrorIs(t, err, tc.want)
			if tc.write != nil {
				require.ErrorIs(t, err, tc.write)
			}
			require.Equal(t, tc.calls, executor.intakes)
			require.Equal(t, tc.deferred, repo.deferred)
			require.Equal(t, tc.refused, repo.refused)
		})
	}
}

func TestCompletionDispatchRetryDecision(t *testing.T) {
	t.Parallel()
	failure := xerror.New(xerror.KindUnavailable, "TEST_RETRY_UNAVAILABLE", "retry unavailable")
	for _, tc := range []struct {
		name     string
		setup    func(*dispatchOutcomeStore, *dispatchOutcomeExecutor, *model.PipelineCompletionSnapshot)
		want     error
		deferred string
		accepted bool
	}{
		{"resolved", func(_ *dispatchOutcomeStore, _ *dispatchOutcomeExecutor, s *model.PipelineCompletionSnapshot) {
			s.State = "completed"
		}, nil, "", false},
		{"fence", func(r *dispatchOutcomeStore, _ *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			r.fenceErr = failure
		}, failure, "dispatch_retry_pending", false},
		{"history", func(r *dispatchOutcomeStore, _ *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			r.listErr = failure
		}, failure, "dispatch_retry_pending", false},
		{"missing attempt", func(_ *dispatchOutcomeStore, e *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			e.runs = nil
		}, ErrPipelineNotFound, "dispatch_retry_pending", false},
		{"missing root", func(_ *dispatchOutcomeStore, e *dispatchOutcomeExecutor, s *model.PipelineCompletionSnapshot) {
			s.ChildRunSlug = "gone"
			e.runs["child-run"].Metadata.Source.AttemptNumber = 2
			e.runs["child-run"].Metadata.Source.RootRunSlug = s.ChildRunSlug
		}, ErrPipelineNotFound, "dispatch_retry_pending", false},
		{"mismatched root", func(_ *dispatchOutcomeStore, e *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			e.runs["child-run"].Metadata.Source.AttemptNumber = 2
			e.runs["child-run"].Metadata.Source.RootRunSlug = "gone"
		}, nil, "dispatch_retry_pending", false},
		{"intake", func(_ *dispatchOutcomeStore, e *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			e.intakeErr = failure
		}, failure, "dispatch_retry_pending", false},
		{"record", func(r *dispatchOutcomeStore, _ *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			r.recordErr = failure
		}, failure, "dispatch_retry_pending", true},
		{"capacity", func(_ *dispatchOutcomeStore, e *dispatchOutcomeExecutor, _ *model.PipelineCompletionSnapshot) {
			e.intakeErr = admissionsvc.ErrAdmissionDenied
		}, nil, "capacity_waiting", false},
		{"expired", func(r *dispatchOutcomeStore, _ *dispatchOutcomeExecutor, s *model.PipelineCompletionSnapshot) {
			s.ArtifactHandoff = artifactAdmissionConfig().ArtifactHandoff
			s.ArtifactExpiresAt = r.evaluatedAt
		}, nil, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := pipelinetriggers.CompletionDispatchRef{ID: 5, OrgSlug: "org", ProjectSlug: "project", EnvironmentSlug: "dev", FailedRunSlug: "child-run"}
			repo := &dispatchOutcomeStore{finalizations: []pipelinetriggers.CompletionDispatchRef{ref}}
			repo.evaluatedAt = fixedTestTime()
			snapshot := &model.PipelineCompletionSnapshot{
				State: "accepted", ChildRunSlug: ref.FailedRunSlug,
				PipelineSlug: "child", VersionHash: "pinned",
				TriggerSlug: "on-success", TriggerRevision: 1,
				RetryPolicy: model.PipelineTriggerRetryPolicy{
					Enabled: true, MaxAttempts: 3, BackoffStrategy: model.PipelineTriggerBackoffStrategyFixed,
					InitialDelaySeconds: 10, MaxDelaySeconds: 10,
					RetryableFailureKinds: []model.PipelineTriggerRetryFailureKind{model.PipelineTriggerRetryFailureKindDataSource},
				},
			}
			kind := "data_source"
			executor := &dispatchOutcomeExecutor{}
			executor.runs = map[string]*pipelinesvc.PipelineRunDetail{"child-run": {Metadata: pipelinesvc.PipelineRunMetadata{
				RunSlug:                 "child-run",
				PipelineSlug:            "child",
				PipelineVersionSpecHash: "pinned", Status: "failed",
				StartedAt: repo.evaluatedAt, FailureKind: &kind,
				Source: pipelinerun.RunSourceSummary{AttemptNumber: 1, RootRunSlug: ref.FailedRunSlug},
			}}}
			tc.setup(repo, executor, snapshot)
			dispatcher := CompletionDispatcher{enabled: true, txm: testutil.FakeTransactionManager{}, repo: repo, checker: completionRetryChecker{snapshot}, executor: executor}
			err := dispatcher.Dispatch(t.Context())
			if tc.name == "mismatched root" {
				require.ErrorContains(t, err, "does not match its failed attempt")
			} else {
				require.ErrorIs(t, err, tc.want)
			}
			if tc.deferred != "" {
				require.Equal(t, []string{tc.deferred}, repo.deferred)
			} else {
				require.Empty(t, repo.deferred)
			}
			if tc.accepted {
				require.Equal(t, []time.Time{repo.evaluatedAt.Add(10 * time.Second)}, executor.accepted)
			} else {
				require.Empty(t, executor.accepted)
			}
			require.Empty(t, repo.executionArgs)
			if tc.name == "expired" {
				require.NoError(t, dispatcher.Dispatch(t.Context()))
				require.Len(t, repo.records, 1)
				require.Equal(t, model.PipelineTriggerRetryAttemptStatusSkipped, repo.records[0].Status)
				require.Equal(t, "artifact_expired", repo.records[0].DecisionReason)
				require.Empty(t, executor.accepted)
			} else {
				require.Empty(t, repo.records)
			}
			if tc.name == "capacity" {
				executor.intakeErr = nil
				require.NoError(t, dispatcher.Dispatch(t.Context()))
				require.NoError(t, dispatcher.Dispatch(t.Context()))
				require.Len(t, repo.records, 1)
				require.Equal(t, model.PipelineTriggerRetryAttemptStatusQueued, repo.records[0].Status)
				require.Equal(t, []time.Time{repo.evaluatedAt.Add(10 * time.Second)}, executor.accepted)
				var saved jobs.PipelineRunExecutionArgs
				require.NoError(t, json.Unmarshal(repo.executionArgs, &saved))
				require.Equal(t, executor.accepted[0], saved.ScheduledAt)
			}
		})
	}
}

func TestCompletionDispatchRepairRejectsInvalidExecution(t *testing.T) {
	t.Parallel()
	snapshot := &model.PipelineCompletionSnapshot{State: "accepted", ChildRunSlug: "root", PipelineSlug: "child", VersionHash: "version", ResolutionDigest: "digest"}
	args := jobs.PipelineRunExecutionArgs{
		CompletionSnapshotID: 1, OrganizationSlug: "other", ProjectSlug: "project", EnvironmentSlug: "dev",
		PipelineSlug: "child", PipelineVersionHash: "version",
		DeploymentResolutionDigest: &snapshot.ResolutionDigest, RunSlug: "root-retry-2",
		Source: pipelinerun.RunSourceSummary{AttemptNumber: 2, RootRunSlug: "root"},
	}
	raw, err := json.Marshal(args)
	require.NoError(t, err)
	repo := &dispatchOutcomeStore{repairs: []pipelinetriggers.CompletionDispatchRef{{ID: 1, OrgSlug: "org", ProjectSlug: "project", EnvironmentSlug: "dev", Artifact: true, ExecutionArgs: raw}}}
	dispatcher := CompletionDispatcher{enabled: true, txm: testutil.FakeTransactionManager{}, repo: repo, checker: completionRetryChecker{snapshot}}
	require.ErrorContains(t, dispatcher.Dispatch(t.Context()), "identity does not match")
	repo.repairs[0].ExecutionArgs = []byte("{")
	require.ErrorContains(t, dispatcher.Dispatch(t.Context()), "unexpected end")
	snapshot.State = "completed"
	require.NoError(t, dispatcher.Dispatch(t.Context()))
}

func TestCompletionDispatchDisabledRoutesOrdinaryJobs(t *testing.T) {
	t.Parallel()
	_, err := NewCompletionDispatcher(true, nil, nil, nil, nil, nil)
	require.ErrorContains(t, err, "dependencies are required")
	executor := &dispatchOutcomeExecutor{}
	dispatcher := CompletionDispatcher{executor: executor}
	args := jobs.PipelineRunExecutionArgs{RunSlug: "ordinary"}
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(t.Context(), args))
	err = dispatcher.ExecuteQueuedPipelineRun(t.Context(), jobs.PipelineRunExecutionArgs{CompletionSnapshotID: 1})
	var snooze *river.JobSnoozeError
	require.ErrorAs(t, err, &snooze)
	require.ErrorContains(t, err, "snooze")
	require.Equal(t, []jobs.PipelineRunExecutionArgs{args}, executor.queued)
}
