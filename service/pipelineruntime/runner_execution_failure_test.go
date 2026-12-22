package pipelineruntime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	executionruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func failureProjectionRequest() RunRequest {
	p := fullVisibilityPipeline()
	p.Steps[0].Query.OutputContract = incrementalCheckpointRowsContract()
	p.Steps = append(p.Steps, pipelinespec.Step{Kind: "transform", Slug: "project-users", Transform: &pipelinespec.TransformSpec{
		Inputs: map[string]pipelinespec.StepInput{"users": {FromStep: "fetch-users"}},
		SQL:    "SELECT id FROM users", OutputKind: model.TransformOutputKindRows, InputContract: incrementalCheckpointRowsContract(),
	}})
	return RunRequest{OrgSlug: "acme", ProjectSlug: "default", EnvironmentSlug: "prod", RunSlug: "initial", Pipeline: p}
}

func failureProjectionRunner(store pipelinerun.RunStore, reads *int) *Runner {
	return mustNewRunnerWithStore(&testutil.FakeQueryExecutor{ExecuteFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, map[string]any) (*result.ExecutionResult, error) {
		*reads++
		return successfulSQLResult(1), nil
	}}, nil, store, newRunnerPreValidationMockService())
}

type interruptedProjection struct{ cancel context.CancelFunc }

func (p interruptedProjection) ExecuteTransform(ctx context.Context, req TransformExecutionRequest) (*payload.Output, error) {
	if req.OrganizationSlug != "acme" || req.UpstreamPayloads["users"] == nil || req.Transform.SQL != "SELECT id FROM users" {
		return nil, xerror.New(xerror.KindInternal, "TEST_MISSING_PROJECTION_INPUT", "missing projection input")
	}
	p.cancel()
	return nil, ctx.Err()
}

func TestRunnerExecutionFailureRetainsOnlyCompletedSource(t *testing.T) {
	for _, mode := range []string{"runtime unavailable", "canceled transform", "missing payload"} {
		t.Run(mode, func(t *testing.T) {
			store := &fakeRunStore{}
			reads := 0
			r := failureProjectionRunner(store, &reads)
			req := failureProjectionRequest()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch mode {
			case "runtime unavailable":
				r.transformRuntime = nil
			case "canceled transform":
				r.transformRuntime = remoteTransformRuntime{executor: interruptedProjection{cancel}}
			case "missing payload":
				req.pinnedResults = map[slug.Slug]*pipelinerun.StepResult{"fetch-users": pipelinerun.NewStepResult(&result.ExecutionResult{})}
			}
			got, err := r.Run(ctx, req)
			require.Error(t, err)
			require.NotNil(t, got, "%v", err)
			require.Equal(t, "failed", got.Metadata.Status)
			require.NotNil(t, got.Metadata.FailedStep)
			require.Equal(t, slug.Slug("project-users"), *got.Metadata.FailedStep)
			failure := store.timelines["initial"].Failure
			require.NotNil(t, failure)
			require.Equal(t, failureSideTransform, failure.Side)
			require.Equal(t, pipelinerun.FailureReasonCodeTransformRuntimeFailed, failure.ReasonCode)
			require.NotEmpty(t, failure.ActionHint)
			require.Len(t, got.StepResults, 1)
			cp := store.checkpoints["initial"]
			require.Equal(t, slug.Slug("fetch-users"), cp.StepSlug)
			require.Len(t, cp.Results, 1)
			require.NotNil(t, cp.Results["fetch-users"])
			switch mode {
			case "missing payload":
				require.Zero(t, reads)
				require.ErrorIs(t, err, xerror.UnexpectedUpstreamResultRequired())
				require.Contains(t, failure.ActionHint, "usable output")
			case "canceled transform":
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, reads)
			case "runtime unavailable":
				require.Contains(t, failure.Error, "runtime is required")
				require.Equal(t, 1, reads)
			}
			priorReads := reads
			_, err = r.Replay(t.Context(), ReplayRequest{OrgSlug: "acme", SourceRunSlug: "initial", InputMode: ReplayInputModePinned})
			require.ErrorIs(t, err, ErrReplayUnsupportedMode)
			require.Contains(t, xerror.PublicDetail(err), "complete retained outputs")
			require.Equal(t, priorReads, reads)
			require.Len(t, store.timelines, 1)
		})
	}
}

func TestRunnerExecutionFailureBeforeAdmission(t *testing.T) {
	unavailable := xerror.New(xerror.KindInternal, "TEST_HISTORY_UNAVAILABLE", "history unavailable")
	for _, tc := range []struct {
		name  string
		setup func(*Runner, *RunRequest)
		want  error
	}{
		{"missing organization", func(_ *Runner, q *RunRequest) { q.OrgSlug = "" }, ErrMissingOrgSlug},
		{"missing sink runtime", func(r *Runner, _ *RunRequest) { r.sinkRuntime = nil }, ErrNilSinkRuntime},
		{"missing deployment", func(_ *Runner, q *RunRequest) { q.DeploymentResolutionDigest = "missing" }, deploymentplan.ErrInvalid},
		{"missing compiled plan", func(_ *Runner, q *RunRequest) { q.CompiledPlanDigest = "missing" }, contractplan.ErrInvalid},
		{"history unavailable", func(r *Runner, _ *RunRequest) {
			r.store.(*fakeRunStore).previousSuccessFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, int64, time.Time) (*executionruntime.SuccessfulRun, error) {
				return nil, unavailable
			}
		}, unavailable},
		{"secret lookup failed", func(r *Runner, q *RunRequest) {
			q.Pipeline.Steps[0].Query.Parameters = map[string]any{"token": "{{runtime.secrets.API_TOKEN}}"}
			r.environmentSecretResolver = fakeEnvironmentSecretResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) ([]model.RuntimeSecretValue, error) {
				return nil, unavailable
			}}
		}, unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeRunStore{}
			reads := 0
			r := failureProjectionRunner(store, &reads)
			req := failureProjectionRequest()
			tc.setup(r, &req)
			got, err := r.Run(t.Context(), req)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
			require.Zero(t, reads)
			require.Empty(t, store.timelines)
			require.Empty(t, store.checkpoints)
		})
	}
}

func TestRunnerExecutionFailureSinkRepairReusesChecks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		code  pipelinerun.FailureReasonCode
	}{
		{"credentials", xerror.InvalidCredentials(), pipelinerun.FailureReasonCodeDataSourceCredentialsFailed},
		{"timeout", xerror.Timeout(xerror.DataSource), pipelinerun.FailureReasonCodeDataSourceTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeRunStore{}
			writes := 0
			r := checkTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
				writes++
				if writes == 1 {
					return tc.cause
				}
				return nil
			}})
			req := checkTestRequest(t)
			got, err := r.Run(t.Context(), req)
			require.ErrorIs(t, err, tc.cause)
			require.NotNil(t, got)
			require.NotNil(t, got.Timeline.Failure)
			require.Equal(t, tc.code, got.Timeline.Failure.ReasonCode)
			require.Equal(t, slug.Slug("project"), store.checkpoints[req.RunSlug].StepSlug)
			replay, err := r.Replay(t.Context(), ReplayRequest{OrgSlug: req.OrgSlug, SourceRunSlug: req.RunSlug, ReplayRunSlug: "repair", InputMode: ReplayInputModePinned})
			require.NoError(t, err)
			require.Equal(t, 2, writes)
			require.Equal(t, "succeeded", replay.Metadata.Status)
			checks := store.timelines["repair"].StructuralChecks
			require.Len(t, checks, 4)
			var repairedSteps []slug.Slug
			for _, check := range checks {
				repairedSteps = append(repairedSteps, check.Step)
				if check.Step == "deliver" {
					require.Equal(t, pipelinerun.CheckStatusPassed, check.Status)
					continue
				}
				require.Equal(t, pipelinerun.CheckStatusSkipped, check.Status)
				require.Equal(t, "retained_output_reused", check.ReasonCode)
				require.Equal(t, req.RunSlug, check.ReusedFromRun)
			}
			require.ElementsMatch(t, []slug.Slug{"fetch", "project", "project", "deliver"}, repairedSteps)
		})
	}
}

func TestRunnerExecutionFailureTerminalWritePreservesBothCauses(t *testing.T) {
	lost := xerror.New(xerror.KindInternal, "TEST_TERMINAL_STORAGE_OFFLINE", "terminal storage offline")
	store := &fakeRunStore{persistRunFn: func(_ context.Context, _, _, _ slug.Slug, _ *pipelinespec.Pipeline, run *pipelinerun.RunResult) error {
		if run.Metadata.Status == "failed" {
			return lost
		}
		return nil
	}}
	r := checkTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error { return context.Canceled }})
	req := checkTestRequest(t)
	got, err := r.Run(t.Context(), req)
	require.Nil(t, got)
	require.ErrorIs(t, err, lost)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, "running", store.timelines[req.RunSlug].Status)
	require.Equal(t, slug.Slug("project"), store.checkpoints[req.RunSlug].StepSlug)
	_, err = r.Replay(t.Context(), ReplayRequest{OrgSlug: req.OrgSlug, SourceRunSlug: req.RunSlug, InputMode: ReplayInputModePinned})
	require.ErrorIs(t, err, ErrReplayUnsafe)
}

func TestRunnerExecutionFailureUnresolvedParameter(t *testing.T) {
	req := failureProjectionRequest()
	req.Pipeline = fullVisibilityPipeline()
	next := fullVisibilityPipeline().Steps[0]
	next.Slug = "fetch-details"
	next.Query.Parameters = map[string]any{"filter": "$steps.fetch-users.documents"}
	req.Pipeline.Steps = append(req.Pipeline.Steps, next)
	store := &fakeRunStore{}
	reads := 0
	got, err := failureProjectionRunner(store, &reads).Run(t.Context(), req)
	require.ErrorIs(t, err, pipelinerun.ErrRefUnknownField)
	require.NotNil(t, got)
	require.NotNil(t, got.Timeline.Failure)
	require.Equal(t, pipelinerun.FailureReasonCodeSourceQueryFailed, got.Timeline.Failure.ReasonCode)
	require.Contains(t, got.Timeline.Failure.ActionHint, "parameter reference")
	require.Equal(t, 1, reads)
	require.Equal(t, slug.Slug("fetch-users"), store.checkpoints[req.RunSlug].StepSlug)
}

type unavailableReplayStore struct {
	*fakeRunStore
	checkpointErr, timelineErr error
}

func (s unavailableReplayStore) GetCheckpoint(ctx context.Context, org, project, env slug.Slug, run string) (*pipelinerun.ReplayCheckpoint, error) {
	if s.checkpointErr != nil {
		return nil, s.checkpointErr
	}
	return s.fakeRunStore.GetCheckpoint(ctx, org, project, env, run)
}

func (s unavailableReplayStore) Get(ctx context.Context, org, project, env slug.Slug, run string) (*pipelinerun.RunTimeline, error) {
	if s.timelineErr != nil {
		return nil, s.timelineErr
	}
	return s.fakeRunStore.Get(ctx, org, project, env, run)
}

func TestRunnerExecutionFailureRejectsUnusableHistory(t *testing.T) {
	offline := xerror.New(xerror.KindInternal, "TEST_HISTORY_READ_FAILED", "history read failed")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"checkpoint offline", offline},
		{"timeline offline", offline},
		{"missing execution context", ErrReplayUnsupportedMode},
		{"invalid plan", contractplan.ErrInvalid},
		{"missing organization", ErrMissingOrgSlug},
		{"missing store", ErrReplayRunNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := unavailableReplayStore{fakeRunStore: &fakeRunStore{}}
			cp := pipelinerun.ReplayCheckpoint{Pipeline: fullVisibilityPipeline(), StepSlug: "fetch-users", Results: map[slug.Slug]*pipelinerun.StepResult{"fetch-users": pipelinerun.NewStepResult(successfulSQLResult(1))}}
			timeline := pipelinerun.RunTimeline{Status: "failed", ExecutionContext: &executionruntime.ExecutionContext{RunSlug: "initial"}}
			req := ReplayRequest{OrgSlug: "acme", SourceRunSlug: "initial", InputMode: ReplayInputModePinned}
			switch tc.name {
			case "checkpoint offline":
				store.checkpointErr = offline
			case "timeline offline":
				store.timelineErr = offline
			case "missing execution context":
				timeline.ExecutionContext = nil
			case "invalid plan":
				cp.CompiledPlan = []byte("{}")
			case "missing organization":
				req.OrgSlug = ""
			}
			store.timelines = map[string]pipelinerun.RunTimeline{"initial": timeline}
			store.checkpoints = map[string]pipelinerun.ReplayCheckpoint{"initial": cp}
			reads := 0
			r := failureProjectionRunner(store, &reads)
			if tc.name == "missing store" {
				r.store = nil
			}
			got, err := r.Replay(t.Context(), req)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
			require.Zero(t, reads)
			require.Len(t, store.timelines, 1)
			require.Len(t, store.checkpoints, 1)
		})
	}
}

func TestRunnerExecutionFailureRejectsMissingScope(t *testing.T) {
	r := &Runner{}
	ctx := t.Context()
	_, err := r.TimelineByRunSlug(ctx, "acme", "etl", "prod", "initial")
	require.ErrorIs(t, err, ErrNilRunStore)
	r.store = NewNoopRunStore()
	_, err = r.TimelineByRunSlug(ctx, "", "etl", "prod", "initial")
	require.ErrorIs(t, err, ErrMissingOrgSlug)
	p := failureProjectionRequest().Pipeline
	require.ErrorIs(t, r.PreValidateTransforms(ctx, "", p), ErrMissingOrgSlug)
	require.ErrorIs(t, r.PreValidateTransforms(ctx, "acme", p), ErrNilDataSourceService)
}

func TestRunnerExecutionFailureStopsAtLostJournal(t *testing.T) {
	for _, stage := range []string{"before transform", "retained check", "terminal fallback"} {
		t.Run(stage, func(t *testing.T) {
			outage := xerror.New(xerror.KindInternal, "TEST_JOURNAL_OFFLINE", "journal offline")
			fallback := xerror.New(xerror.KindInternal, "TEST_FINALIZATION_FAILED", "finalization failed")
			store := &fakeRunStore{}
			writes := 0
			r := checkTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error { writes++; return nil }})
			req := checkTestRequest(t)
			if stage == "retained check" {
				_, err := r.Run(t.Context(), req)
				require.NoError(t, err)
				writes = 0
			}
			store.persistRunFn = func(ctx context.Context, _, _, _ slug.Slug, _ *pipelinespec.Pipeline, run *pipelinerun.RunResult) error {
				if run.Metadata.Status == "failed" {
					require.NoError(t, ctx.Err())
					if stage == "terminal fallback" {
						return fallback
					}
					return nil
				}
				if stage == "retained check" {
					if run.Timeline.StructuralChecks[0].ReasonCode == "retained_output_reused" {
						return outage
					}
				} else if len(run.Timeline.Events) > 0 && run.Timeline.Events[len(run.Timeline.Events)-1].Type == "step_succeeded" {
					return outage
				}
				return nil
			}
			var got *pipelinerun.RunResult
			var err error
			run := req.RunSlug
			if stage == "retained check" {
				run = "repair"
				got, err = r.Replay(t.Context(), ReplayRequest{OrgSlug: req.OrgSlug, InputMode: ReplayInputModePinned, SourceRunSlug: req.RunSlug, ReplayRunSlug: run})
			} else {
				got, err = r.Run(t.Context(), req)
			}
			require.Nil(t, got)
			require.ErrorIs(t, err, outage)
			require.Zero(t, writes)
			require.NotContains(t, store.checkpoints, run)
			if stage == "terminal fallback" {
				require.ErrorIs(t, err, fallback)
			} else {
				require.Equal(t, "failed", store.timelines[run].Status)
			}
		})
	}
}

type failedWarehouseLookup struct {
	preValidationMockService
	warehouse preValidationMockService
}

func (s failedWarehouseLookup) FindBySlug(ctx context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
	if source == "warehouse" {
		return s.warehouse.FindBySlug(ctx, org, source)
	}
	return s.preValidationMockService.FindBySlug(ctx, org, source)
}

func TestRunnerExecutionFailureSinkLookupPreventsDispatch(t *testing.T) {
	for _, stage := range []string{"missing data source", "offline data source", "offline contract"} {
		t.Run(stage, func(t *testing.T) {
			store := &fakeRunStore{}
			reads, writes := 0, 0
			r := failureProjectionRunner(store, &reads)
			req := failureProjectionRequest()
			req.Pipeline = incrementalCheckpointPipeline()
			req.Pipeline.Steps[0].Query.Incremental = nil
			offline := xerror.New(xerror.KindInternal, "TEST_CATALOG_UNAVAILABLE", "catalog unavailable")
			switch stage {
			case "missing data source":
				r.dataSourceService = failedWarehouseLookup{preValidationMockService: newRunnerPreValidationMockService()}
			case "offline data source":
				r.dataSourceService = failedWarehouseLookup{preValidationMockService: newRunnerPreValidationMockService(), warehouse: preValidationMockService{findBySlugErr: offline}}
			case "offline contract":
				req.Pipeline.Steps[1].Sink.InputContract = nil
				r.executor.(*testQueryExecutorAdapter).getExpectedInputContractFn = func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*payload.Contract, error) { return nil, offline }
			}
			r.sinkRuntime = &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error { writes++; return nil }}
			run, err := r.Run(t.Context(), req)
			require.Error(t, err)
			require.NotNil(t, run, "%v", err)
			require.NotNil(t, run.Timeline.Failure)
			require.Equal(t, failureSideSink, run.Timeline.Failure.Side)
			require.Equal(t, failureKindPlatform, run.Timeline.Failure.Kind)
			if stage == "missing data source" {
				require.ErrorIs(t, err, datasourcessvc.ErrDataSourceNotFound)
			} else {
				require.ErrorIs(t, err, offline)
			}
			require.Equal(t, 1, reads)
			require.Zero(t, writes)
			require.Equal(t, slug.Slug("fetch-users"), store.checkpoints[req.RunSlug].StepSlug)
		})
	}
}

func TestRunnerExecutionFailureWorkerLossUnresolvableSink(t *testing.T) {
	p := incrementalCheckpointPipeline()
	snapshot := executionruntime.ExecutionContext{RunSlug: "initial"}
	invalid := map[slug.Slug]contractplan.Operation{"persist-users": {Role: "sink", Content: []byte("{")}}
	blocker := workerLossBlocker(p, invalid, snapshot)
	require.NotNil(t, blocker)
	require.Equal(t, "persist-users", blocker.BlockedSink)
	require.Contains(t, blocker.BlockedReason, "cannot verify")
	p.Steps[1].Sink.Config = map[string]any{"target": "{{runtime.run.date | invalid}}"}
	blocker = workerLossBlocker(p, nil, snapshot)
	require.NotNil(t, blocker)
	require.Contains(t, blocker.BlockedReason, "cannot resolve")
}
