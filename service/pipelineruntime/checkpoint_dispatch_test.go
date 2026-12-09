package pipelineruntime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/stretchr/testify/require"
)

func TestRepairInputsAreDurableBeforeSinkDispatch(t *testing.T) {
	store := &fakeRunStore{}
	req := progressTestRequest(t)
	sinkCalls := 0
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		sinkCalls++
		checkpoint, ok := store.checkpoints[req.RunSlug]
		require.True(t, ok, "repair inputs must survive a crash inside the provider call")
		require.NotNil(t, checkpoint.Results["fetch"])
		require.Equal(t, slug.Slug("fetch"), checkpoint.StepSlug)
		require.Equal(t, "running", store.timelines[req.RunSlug].Status)
		return nil
	}})
	run, err := runner.Run(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, sinkCalls)
	require.Equal(t, "safe", run.Metadata.Incremental.ReplaySafetyStatus)
}

func TestCheckpointFailurePreventsSinkDispatch(t *testing.T) {
	store := &fakeRunStore{saveCheckpointFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string, pipelinerun.ReplayCheckpoint) error {
		return xerror.Unexpected().Detail("checkpoint storage unavailable")
	}}
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		t.Fatal("checkpoint storage failure must prevent external dispatch")
		return nil
	}})
	_, err := runner.Run(t.Context(), progressTestRequest(t))
	require.ErrorContains(t, err, "checkpoint storage unavailable")
	timeline := store.timelines["checks-test"]
	require.Equal(t, "failed", timeline.Status)
	require.False(t, timeline.Failure.OutcomeUncertain, "a failed pre-dispatch save cannot imply an external effect")
	require.Equal(t, "Sink repair inputs could not be retained before dispatch.", timeline.Failure.Error)
	for _, event := range timeline.Events {
		require.False(t, event.Type == "step_started" && event.Step == "deliver")
	}
}

func TestUndispatchedSinkRecoveryBlocksUnretainedEventInput(t *testing.T) {
	req := progressTestRequest(t)
	contract := &payload.Contract{
		Name: "event", Representation: model.ContractRepresentationJSON, RootShape: model.ContractRootShapeObject,
		Fields: []payload.ContractField{{Name: "id", Type: model.ContractFieldTypeValueInteger, Required: true}},
	}
	req.Pipeline.Steps = []pipelinespec.Step{
		{Kind: "input", Slug: "event", Input: &pipelinespec.InputSpec{OutputContract: contract}},
		{Kind: "sink", Slug: "deliver", Sink: &pipelinespec.SinkSpec{
			Input: &pipelinespec.StepInput{FromStep: "event"}, InputContract: contract,
			DataSourceSlug: "event-destination", OperationType: "http", OperationRef: "deliver",
			IdempotencyClass: pipelinespec.SinkIdempotencyClassNaturallyIdempotent,
		}},
	}
	var err error
	req.EventInput, err = pipelinerun.NewVerifiedJSONEventInput("event", json.RawMessage(`{"id":1}`))
	require.NoError(t, err)
	store := &fakeRunStore{}
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(_ context.Context, input *SinkRuntimeInput) error {
		input.ReplayDecision = sinkReplayDecisionUndispatched
		return xerror.ConnectionFailed(xerror.DataSource)
	}})
	run, err := runner.Run(t.Context(), req)
	require.ErrorIs(t, err, xerror.ConnectionFailed(xerror.DataSource))
	require.NotNil(t, run)
	require.NotNil(t, run.StepResults["event"])
	require.Empty(t, store.checkpoints)
	require.Equal(t, "blocked", run.Metadata.Incremental.ReplaySafetyStatus)
	require.Contains(t, run.Metadata.Incremental.ReplayBlockedReason, `retained output from step "event"`)
	_, err = runner.Replay(t.Context(), ReplayRequest{
		OrgSlug: req.OrgSlug, ProjectSlug: req.ProjectSlug, EnvironmentSlug: req.EnvironmentSlug,
		SourceRunSlug: req.RunSlug, InputMode: ReplayInputModePinned,
	})
	require.ErrorIs(t, err, ErrReplayRunNotFound)
}

func TestFullRunReportsUnresolvedSinkRecovery(t *testing.T) {
	store := &fakeRunStore{}
	req := progressTestRequest(t)
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(_ context.Context, input *SinkRuntimeInput) error {
		if input.RunSlug != req.RunSlug {
			input.ReplayDecision = sinkReplayDecisionUnresolvedEffect
			return errSinkReplayBlocked
		}
		input.EffectState = pipelinerun.SinkEffectStateInProgress
		return xerror.ConnectionFailed(xerror.DataSource)
	}})
	assertBlocked := func(run *pipelinerun.RunResult) {
		t.Helper()
		require.NotNil(t, run)
		require.Equal(t, "full", run.Metadata.Incremental.Mode)
		require.Equal(t, "not_applicable", run.Metadata.Incremental.CheckpointStatus)
		require.Equal(t, "blocked", run.Metadata.Incremental.ReplaySafetyStatus)
		require.Empty(t, run.IncrementalDiagnostics.Sources)
		safety := run.IncrementalDiagnostics.ReplaySafety
		require.Equal(t, "blocked", safety.Status)
		require.Equal(t, "deliver", safety.BlockedSink)
		require.Contains(t, safety.BlockedReason, "still unconfirmed")
		require.Equal(t, safety.BlockedReason, run.Metadata.Incremental.ReplayBlockedReason)
	}

	run, err := runner.Run(t.Context(), req)
	require.Error(t, err)
	assertBlocked(run)

	recovery, err := runner.Replay(t.Context(), ReplayRequest{
		OrgSlug: req.OrgSlug, ProjectSlug: req.ProjectSlug, EnvironmentSlug: req.EnvironmentSlug,
		SourceRunSlug: req.RunSlug, ReplayRunSlug: "recover-uncertain-write", InputMode: ReplayInputModePinned,
	})
	require.ErrorIs(t, err, ErrReplayUnsafe)
	assertBlocked(recovery)
}

func TestFullRunUsesRecoveryRulesForUnsafeSibling(t *testing.T) {
	for _, tc := range []struct {
		name        string
		noOpSibling bool
		failedClaim bool
		otherInput  bool
		wantBlocker string
		wantReason  string
	}{
		{name: "successful unsafe sibling", wantBlocker: "append-audit", wantReason: "successful sibling sink"},
		{name: "released claim with successful unsafe sink on another input", otherInput: true, wantBlocker: "append-audit", wantReason: "successful sibling sink"},
		{name: "skipped unsafe sibling", noOpSibling: true, failedClaim: true, wantBlocker: "deliver", wantReason: "still unconfirmed"},
		{name: "refused before writing", noOpSibling: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := progressTestRequest(t)
			audit := req.Pipeline.Steps[1]
			auditSink := *audit.Sink
			auditSink.IdempotencyClass = pipelinespec.SinkIdempotencyClassUnsafe
			audit.Slug, audit.Sink = "append-audit", &auditSink
			req.Pipeline.Steps = []pipelinespec.Step{req.Pipeline.Steps[0], audit, req.Pipeline.Steps[1]}
			if tc.otherInput {
				otherRead := req.Pipeline.Steps[0]
				otherRead.Slug = "read-audit"
				query := *otherRead.Query
				query.Parameters = map[string]any{"rows": "$steps.fetch.rows"}
				otherRead.Query = &query
				auditSink.Input = &pipelinespec.StepInput{FromStep: otherRead.Slug}
				req.Pipeline.Steps = []pipelinespec.Step{req.Pipeline.Steps[0], otherRead, audit, req.Pipeline.Steps[2]}
			}
			runner := progressTestRunner(t, &fakeRunStore{}, &fakeSinkRuntime{executeFn: func(_ context.Context, input *SinkRuntimeInput) error {
				if input.SinkStepSlug == audit.Slug {
					if tc.noOpSibling {
						input.DeliveryOutcome = "no_op"
					}
					return nil
				}
				if tc.failedClaim {
					input.EffectState = pipelinerun.SinkEffectStateInProgress
				}
				if tc.otherInput {
					input.ReplayDecision = sinkReplayDecisionUndispatched
				}
				return xerror.ConnectionFailed(xerror.DataSource)
			}})

			run, err := runner.Run(t.Context(), req)
			require.Error(t, err)
			require.NotNil(t, run, "run error: %v", err)
			safety := run.IncrementalDiagnostics.ReplaySafety
			if tc.wantBlocker == "" {
				require.Equal(t, "safe", safety.Status)
				return
			}
			require.Equal(t, "blocked", safety.Status)
			require.Equal(t, tc.wantBlocker, safety.BlockedSink)
			require.Contains(t, safety.BlockedReason, tc.wantReason)
			if tc.otherInput {
				recovery, err := runner.Replay(t.Context(), ReplayRequest{
					OrgSlug: req.OrgSlug, ProjectSlug: req.ProjectSlug, EnvironmentSlug: req.EnvironmentSlug,
					SourceRunSlug: req.RunSlug, ReplayRunSlug: "recover-after-pre-dispatch", InputMode: ReplayInputModePinned,
				})
				require.ErrorIs(t, err, ErrReplayUnsafe)
				require.ErrorContains(t, err, "successful sibling sink")
				require.Nil(t, recovery)
			}
		})
	}
}

func TestHubSpotUpsertConnectionHintRequiresAnUnresolvedBatch(t *testing.T) {
	t.Parallel()
	connection := xerror.ConnectionFailed(xerror.DataSource)
	permission := xerror.Forbidden(xerror.DataSource)
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"unresolved batch", &crm.UpsertBatchError{Unresolved: 2, Cause: connection}, "Check the affected records at the destination before retrying."},
		{"before dispatch", &crm.UpsertBatchError{Undispatched: 2, Cause: connection}, dataSourceActionHint(connection)},
		{"explicit permission refusal", &crm.UpsertBatchError{Unresolved: 2, Cause: permission}, dataSourceActionHint(permission)},
		{"unrelated connection failure", connection, dataSourceActionHint(connection)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := progressTestRequest(t)
			runner := progressTestRunner(t, &fakeRunStore{}, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
				return tc.err
			}})
			run, err := runner.Run(t.Context(), req)
			require.Error(t, err)
			require.NotNil(t, run)
			require.Equal(t, tc.want, run.Timeline.Failure.ActionHint)
			var progress *crm.UpsertBatchError
			if xerror.As(tc.err, &progress) {
				require.Equal(t, progress.Error(), run.Timeline.Failure.Error)
			}
		})
	}
}

func TestStandingCheckpointRefusalPreservesPartialSinkProgress(t *testing.T) {
	req := progressTestRequest(t)
	actor := model.UserEventActor("worker")
	ctx := authorization.WithStandingSchedulePublication(t.Context(), authorization.StandingTriggerTarget{
		Org: req.OrgSlug, Project: req.ProjectSlug, Environment: req.EnvironmentSlug,
		Pipeline: req.Pipeline.Metadata.Slug, Trigger: "standing", Revision: 1,
	}, slug.Slug(req.RunSlug), 1, actor)
	progress := &crm.UpsertBatchError{Confirmed: 2, Unresolved: 1, Undispatched: 3}
	sinkCalled := false
	store := &fakeRunStore{saveCheckpointFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string, pipelinerun.ReplayCheckpoint) error {
		if sinkCalled {
			return authorization.ErrQueuedAuthorityLost
		}
		return nil
	}}
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		sinkCalled = true
		return progress
	}})
	run, err := runner.Run(ctx, req)
	require.True(t, sinkCalled)
	require.Nil(t, run)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	var retained *crm.UpsertBatchError
	require.ErrorAs(t, err, &retained)
	require.Same(t, progress, retained)
	require.Equal(t, "running", store.timelines[req.RunSlug].Status)
}

func TestStandingRecoveryRejectsCheckpointWithoutFinalRun(t *testing.T) {
	req := progressTestRequest(t)
	ctx := authorization.WithStandingSchedulePublication(t.Context(), authorization.StandingTriggerTarget{
		Org: req.OrgSlug, Project: req.ProjectSlug, Environment: req.EnvironmentSlug,
		Pipeline: req.Pipeline.Metadata.Slug, Trigger: "standing", Revision: 1,
	}, slug.Slug(req.RunSlug), 1, model.UserEventActor("worker"))

	store := &fakeRunStore{persistRunFn: func(_ context.Context, _, _, _ slug.Slug, _ *pipelinespec.Pipeline, run *pipelinerun.RunResult) error {
		if run.Metadata.Status == "succeeded" {
			return xerror.Unexpected().Detail("synthetic run persistence failure")
		}
		return nil
	}}
	sinkCalls := 0
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		sinkCalls++
		return nil
	}})

	run, err := runner.Run(ctx, req)
	require.Nil(t, run)
	require.ErrorContains(t, err, "synthetic run persistence failure")
	require.Contains(t, store.checkpoints, req.RunSlug)
	require.Equal(t, "running", store.timelines[req.RunSlug].Status)

	_, err = runner.Replay(t.Context(), ReplayRequest{
		OrgSlug: req.OrgSlug, ProjectSlug: req.ProjectSlug, EnvironmentSlug: req.EnvironmentSlug,
		SourceRunSlug: req.RunSlug, InputMode: ReplayInputModePinned,
	})
	require.ErrorIs(t, err, ErrReplayUnsafe)
	require.Equal(t, 1, sinkCalls)
}

func TestTransformedRepairInputsAreRetainedBeforeDispatch(t *testing.T) {
	store := &fakeRunStore{}
	req := checkTestRequest(t)
	sinkCalls := 0
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		sinkCalls++
		checkpoint := store.checkpoints[req.RunSlug]
		require.NotNil(t, checkpoint.Results["fetch"])
		require.NotNil(t, checkpoint.Results["project"])
		require.Equal(t, slug.Slug("project"), checkpoint.StepSlug)
		return nil
	}})
	runner.transformRuntime = &fakeTransformRuntime{executeFn: func(*pipelinespec.TransformSpec, *payload.Payload) (*payload.Output, error) {
		return &payload.Output{OutputKind: model.TransformOutputKindRows, RowCount: 1, ColumnNames: []string{"id"}, Rows: []map[string]any{{"id": 2}}}, nil
	}}
	_, err := runner.Run(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, sinkCalls)
}

func TestOversizedRepairInputsAreExcludedFromEarlyRetention(t *testing.T) {
	store := &fakeRunStore{}
	req := progressTestRequest(t)
	// The bound includes the immutable pipeline as well as intermediate outputs.
	req.Pipeline.Metadata.Name = strings.Repeat("x", 10*1024*1024)
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		require.Empty(t, store.checkpoints)
		return nil
	}})
	_, err := runner.Run(t.Context(), req)
	require.NoError(t, err)
	require.Contains(t, store.checkpoints, req.RunSlug, "terminal checkpointing keeps its existing size behavior")
}

func TestSecretBearingRunDoesNotRetainPreDispatchRepairInputs(t *testing.T) {
	store := &fakeRunStore{}
	req := progressTestRequest(t)
	req.Pipeline.Steps[0].Query.Parameters = map[string]any{"token": "{{runtime.secrets.TOKEN}}"}
	runner := progressTestRunner(t, store, &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
		require.Empty(t, store.checkpoints, "redacted outputs cannot reproduce an exact interrupted write")
		return nil
	}})
	runner.environmentSecretResolver = fakeEnvironmentSecretResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) ([]model.RuntimeSecretValue, error) {
		return []model.RuntimeSecretValue{{Key: "TOKEN", Value: "synthetic-test-secret"}}, nil
	}}
	_, err := runner.Run(t.Context(), req)
	require.NoError(t, err)
	require.Contains(t, store.checkpoints, req.RunSlug, "terminal checkpointing keeps its existing redaction behavior")
}

func TestWorkerLossRecoveryRejectsUnsafeOrIncompleteInputs(t *testing.T) {
	for _, mode := range []string{"unsafe", "unknown", "attempt-target", "ordinary-attempt-target", "s3-no-overwrite", "missing-output", "missing-transform", "missing-checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			store := &fakeRunStore{}
			req := progressTestRequest(t)
			runner := progressTestRunner(t, store, &fakeSinkRuntime{})
			_, err := runner.Run(t.Context(), req)
			require.NoError(t, err)
			timeline := store.timelines[req.RunSlug]
			timeline.Status = "failed"
			timeline.Failure = &pipelinerun.FailureContext{ReasonCode: pipelinerun.FailureReasonCodeWorkerOwnershipLost}
			store.timelines[req.RunSlug] = timeline
			checkpoint := store.checkpoints[req.RunSlug]
			switch mode {
			case "unsafe":
				checkpoint.Pipeline.Steps[1].Sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassUnsafe
			case "unknown":
				checkpoint.Pipeline.Steps[1].Sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassUnknown
			case "attempt-target", "ordinary-attempt-target":
				if mode == "ordinary-attempt-target" {
					timeline.Failure = &pipelinerun.FailureContext{Side: "sink"}
					store.timelines[req.RunSlug] = timeline
				}
				checkpoint.Pipeline.Steps[1].Sink.Config = map[string]any{"target": "{{runtime.run.slug}}"}
			case "s3-no-overwrite":
				checkpoint.Pipeline.Steps[1].Sink.OperationType = "s3"
				checkpoint.Pipeline.Steps[1].Sink.Config = map[string]any{"key": "out.json", "overwrite": false}
			case "missing-transform":
				checkpoint.Pipeline.Steps[1].Sink.Input.FromStep = "project"
				checkpoint.Pipeline.Steps = append(checkpoint.Pipeline.Steps, pipelinespec.Step{Kind: "transform", Slug: "project", Transform: &pipelinespec.TransformSpec{SQL: "SELECT id FROM rows", OutputKind: model.TransformOutputKindRows, Inputs: map[string]pipelinespec.StepInput{"rows": {FromStep: "fetch"}}, OutputContract: &payload.Contract{Name: "rows", Representation: model.ContractRepresentationRows}}})
			case "missing-output":
				delete(checkpoint.Results, "fetch")
			case "missing-checkpoint":
				delete(store.checkpoints, req.RunSlug)
			}
			if mode != "missing-checkpoint" {
				store.checkpoints[req.RunSlug] = checkpoint
			}
			runner.sinkRuntime = &fakeSinkRuntime{executeFn: func(context.Context, *SinkRuntimeInput) error {
				t.Fatal("unsupported recovery must not dispatch")
				return nil
			}}
			_, err = runner.Recover(t.Context(), ReplayRequest{OrgSlug: req.OrgSlug, ProjectSlug: req.ProjectSlug, EnvironmentSlug: req.EnvironmentSlug, SourceRunSlug: req.RunSlug, ReplayRunSlug: "repair"})
			require.NotEmpty(t, xerror.PublicDetail(err), "operator refusal must explain how to proceed without re-reading sources")
			switch mode {
			case "unsafe", "unknown", "attempt-target", "ordinary-attempt-target", "s3-no-overwrite":
				require.ErrorIs(t, err, ErrReplayUnsafe)
			case "missing-transform":
				require.ErrorIs(t, err, ErrReplayUnsupportedMode)
			default:
				require.ErrorIs(t, err, ErrReplayRunNotFound)
			}
		})
	}
}
