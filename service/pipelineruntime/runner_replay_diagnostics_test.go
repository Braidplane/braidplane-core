package pipelineruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	filepayload "github.com/Braidplane/braidplane-core/pkg/payload/file"
	pipelinegraph "github.com/Braidplane/braidplane-core/pkg/pipeline/graph"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	transformsql "github.com/Braidplane/braidplane-core/pkg/pipeline/transform/sql"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestRunnerReplayDiagnosticsMaskedFilesAndCauses(t *testing.T) {
	redactor := newRuntimeSecretRedactor([]model.RuntimeSecretValue{{Value: "private"}, {Value: "private-folder"}, {}, {Value: "private"}})
	path := "archive/private-folder/orders.csv"
	details := &pipelinerun.StepOutputDetails{TargetPath: &path, File: &filepayload.FilePayloadMetadata{Filename: "private-orders.csv"}}
	run := &pipelinerun.RunResult{Timeline: pipelinerun.RunTimeline{Snapshots: []pipelinerun.StepSnapshot{
		{Output: &pipelinerun.StepOutputSnapshot{}},
		{Output: &pipelinerun.StepOutputSnapshot{Details: details}},
	}}}
	redactRunResultSecrets(run, redactor)
	require.Equal(t, "archive/"+runtimeSecretRedaction+"/orders.csv", path)
	require.Equal(t, runtimeSecretRedaction+"-orders.csv", details.File.Filename)
	cause := xerror.New(xerror.KindInternal, "TEST_CANNOT_OPEN_PRIVATE_FOLDER", "cannot open private-folder")
	masked := redactor.RedactError(cause)
	require.EqualError(t, masked, "cannot open "+runtimeSecretRedaction)
	require.ErrorIs(t, masked, cause)
	require.Same(t, context.Canceled, redactor.RedactError(context.Canceled))
}

func TestRunnerReplayDiagnosticsCheckpointDisplay(t *testing.T) {
	for raw, want := range map[string]string{
		"{": "redacted", "9007199254740993": "9007199254740993", `"   "`: "",
		`"2026-03-02T01:00:00+01:00"`:       "2026-03-02",
		`"` + strings.Repeat("x", 81) + `"`: strings.Repeat("x", 77) + "...",
	} {
		require.Equal(t, want, CheckpointValueSummary("watermark", json.RawMessage(raw)))
	}
	require.Equal(t, "full source", checkpointWindowSummary(nil, nil).Summary)
	input := &pipelinerun.IncrementalCheckpointInput{LowerBound: json.RawMessage("1"), UpperBound: json.RawMessage("2"), Window: &pipelinerun.IncrementalSourceWindow{DisplayMetadata: json.RawMessage(`{"summary":" first partition "}`)}}
	require.Equal(t, "first partition", checkpointWindowSummary(input, nil).Summary)
	input.Window.DisplayMetadata = json.RawMessage("[]")
	require.Equal(t, "1 to 2", checkpointWindowSummary(input, nil).Summary)
}

func TestRunnerReplayDiagnosticsIncompleteDeliveryBlocksProgress(t *testing.T) {
	p := incrementalCheckpointPipeline()
	graph, err := pipelinegraph.Normalize(p)
	require.NoError(t, err)
	source := p.Steps[0]
	lookup, incremental, err := incrementalCheckpointLookupForStep(p.Metadata.Slug, 1, "", source, source.Query.OperationRef, nil, false)
	require.NoError(t, err)
	require.True(t, incremental)
	require.Equal(t, pipelinerun.DefaultIncrementalCheckpointNamespace, lookup.CheckpointNamespace)
	step, reason, blocked := incrementalCheckpointBlocker(graph, source.Slug, nil, nil, nil)
	require.True(t, blocked)
	require.Equal(t, p.Steps[1].Slug, step)
	require.Equal(t, "dependent sink did not complete", reason)
	failure := &pipelinerun.FailureContext{Step: source.Slug, Error: "interrupted"}
	step, reason, blocked = incrementalCheckpointBlocker(graph, source.Slug, nil, nil, failure)
	require.True(t, blocked)
	require.Equal(t, failure.Step, step)
	require.Equal(t, failure.Error, reason)
	windows := incrementalSourceWindowsFromObservations(map[slug.Slug]*pipelinerun.IncrementalCheckpointObservation{source.Slug: nil})
	require.Empty(t, windows)
	transition := pipelinerun.IncrementalCheckpointTransition{SourceStepSlug: source.Slug}
	require.Equal(t, checkpointStatusSkipped, checkpointCommitResult(nil, nil, transition, true, pipelinerun.IncrementalRunOptions{}).Status)
	transition.Status = pipelinerun.IncrementalCheckpointTransitionCommitted
	events := checkpointTimelineEvents(time.Time{}, []pipelinerun.IncrementalCheckpointTransition{transition}, pipelinerun.IncrementalRunDiagnostics{})
	require.Len(t, events, 1)
	require.Equal(t, "checkpoint_committed", events[0].Type)
	require.Equal(t, "committed", events[0].Status)
}

func TestRunnerReplayDiagnosticsIgnoreLateSinkSuccess(t *testing.T) {
	p := incrementalCheckpointPipeline()
	graph, err := pipelinegraph.Normalize(p)
	require.NoError(t, err)
	at := time.Unix(100, 0)
	timeline := pipelinerun.RunTimeline{Failure: &pipelinerun.FailureContext{At: at, Step: "persist-users"}, Events: []pipelinerun.TimelineEvent{
		{At: at, Step: "persist-users", Type: "step_succeeded"},
		{At: at.Add(time.Second), Step: "late", Type: "step_succeeded"},
	}}
	require.Equal(t, []slug.Slug{"persist-users"}, successfulSinkStepsBeforeFailure(timeline))
	_, _, blocked := replayUnsafeSiblingSink(graph, timeline, false)
	require.False(t, blocked)
	timeline.Failure = nil
	_, _, blocked = replayUnsafeSiblingSink(graph, timeline, false)
	require.False(t, blocked)
}

func TestRunnerReplayDiagnosticsUnverifiedContracts(t *testing.T) {
	p := failureProjectionRequest().Pipeline
	query, transform := p.Steps[0], p.Steps[1]
	absent := pipelinespec.Step{}
	data := &payload.Payload{Contract: incrementalCheckpointRowsContract()}
	require.Equal(t, payload.VerificationStatusUnknown, runtimePayloadVerificationStatus(query, query, &payload.Payload{}, nil))
	require.Equal(t, payload.VerificationStatusUnknown, runtimePayloadVerificationStatus(absent, query, data, nil))
	require.Equal(t, payload.VerificationStatusUnknown, runtimePayloadVerificationStatus(transform, transform, data, &payload.Payload{VerificationStatus: payload.VerificationStatusStaleIntrospection}))
	result := pipelinerun.NewStepResult(successfulSQLResult(1))
	annotateStepResultPayload(absent, absent, result, nil)
	actual, ok := result.Payload()
	require.True(t, ok)
	require.Nil(t, actual.Contract)
	diagnostics := []pipelinevalidate.EdgeCompatibilityResult{{Compatible: true}, {ToStepSlug: transform.Slug, Compatible: false}}
	require.True(t, hasIncompatibleEdgeDiagnostic(diagnostics))
	step, side := preflightFailureContext(p, diagnostics)
	require.Equal(t, transform.Slug, step)
	require.Equal(t, failureSideTransform, side)
}

func TestRunnerReplayDiagnosticsProducerRepresentations(t *testing.T) {
	contract := incrementalCheckpointRowsContract()
	csv := &payload.Payload{Representation: model.ContractRepresentationCSV, CSV: "id,updated_at\n1,2026-01-01T00:00:00Z\n"}
	require.NoError(t, validateCompositionProducerPayload(csv, contract))
	csv.CSV = "id,updated_at\nwrong,2026-01-01T00:00:00Z\n"
	require.ErrorIs(t, validateCompositionProducerPayload(csv, contract), ErrQueryOutputContractSchemaMismatch)
	require.Error(t, validateCompositionProducerPayload(&payload.Payload{Representation: model.ContractRepresentationJSON, Document: json.RawMessage("{")}, contract))
	require.NoError(t, validateCompositionProducerPayload(&payload.Payload{Representation: model.ContractRepresentationFile}, contract))
}

func TestRunnerReplayDiagnosticsExecutionLimits(t *testing.T) {
	for _, tc := range []struct {
		cause error
		label string
	}{
		{transformsql.ErrWorkBudgetExceeded, "work"},
		{transformsql.ErrIntermediateRowsExceeded, "intermediate_rows"},
		{transformsql.ErrIntermediateBytesExceeded, "intermediate_bytes"},
		{transformsql.ErrOutputRowsExceeded, "output_rows"},
		{transformsql.ErrOutputBytesExceeded, "output_bytes"},
		{transformsql.ErrDepthBudgetExceeded, "depth"},
		{transformsql.ErrExecutionBudgetInterrupted, "timeout_or_cancellation"},
	} {
		require.Equal(t, tc.label, transformBudgetLimitType(fmt.Errorf("project: %w", tc.cause)))
	}
	require.Empty(t, dataSourceActionHint(nil))
	require.Contains(t, dataSourceActionHint(xerror.ExecutionRequestSizeExceeded()), "Reduce the outbound payload")
	require.Contains(t, dataSourceActionHint(xerror.ExecutionRedirectLimitExceeded()), "Review the target URL")
	require.Contains(t, dataSourceActionHint(xerror.ExecutionConcurrencyLimitExceeded()), "Retry after active executions finish")
	for _, runtime := range []transformRuntime{newSQLTransformRuntime(), remoteTransformRuntime{}} {
		output, err := runtime.Execute(t.Context(), "acme", nil, nil)
		require.ErrorIs(t, err, xerror.UnexpectedTransformSpecRequired())
		require.Nil(t, output)
	}
}

func TestRunnerReplayDiagnosticsLegacyOutcome(t *testing.T) {
	run := &pipelinerun.RunResult{Metadata: pipelinerun.RunMetadata{Status: "canceled"}, Timeline: pipelinerun.RunTimeline{Snapshots: []pipelinerun.StepSnapshot{{Step: "fetch"}, {Step: "project"}}}}
	require.Equal(t, "project", lastExecutedStepSlug(nil, run))
	require.Equal(t, "canceled", pipelineOutcome(run, nil))
	run.Metadata.Status = "failed"
	run.Timeline.Failure = &pipelinerun.FailureContext{Kind: failureKindPlatform}
	require.Equal(t, metricOutcomeError, pipelineOutcome(run, nil))
	require.Equal(t, failureKindPlatform, pipelineErrorType(run, nil))
	run.Timeline.Failure.Kind = ""
	require.Equal(t, metricOutcomeError, pipelineErrorType(run, nil))
	_, err := newRunOutcome(nil, nil)
	require.ErrorContains(t, err, "run result is required")
}

func TestRunnerReplayDiagnosticsRejectAmbiguousUpstreams(t *testing.T) {
	p := failureProjectionRequest().Pipeline
	join := namedInputJoinPipeline("SELECT orders.id FROM orders JOIN customers ON orders.customer_id = customers.id", nil)
	broken := failureProjectionRequest().Pipeline
	broken.Steps[1].Transform.Inputs["users"] = pipelinespec.StepInput{FromStep: "missing"}
	for _, tc := range []struct {
		name  string
		p     *pipelinespec.Pipeline
		index int
		want  error
	}{
		{"no pipeline", nil, 1, ErrNilPipeline},
		{"first step", p, 0, ErrTransformUpstreamRequired},
		{"unknown producer", broken, 1, ErrTransformUpstreamRequired},
		{"multiple named inputs", join, 2, ErrTransformUpstreamRequired},
		{"query instead of transform", join, 1, ErrTransformUpstreamRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream, err := resolveTransformUpstreamStepSlug(tc.p, tc.index)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, upstream)
		})
	}
	_, err := resolveTransformInputStepSlugsFromGraph(nil, "project-users")
	require.ErrorIs(t, err, ErrNilPipeline)
	_, err = resolveSinkUpstreamStepSlugFromGraph(nil, "deliver")
	require.ErrorIs(t, err, ErrNilPipeline)
	_, err = resolveSinkUpstreamStepSlug(nil, 0)
	require.ErrorIs(t, err, ErrNilPipeline)
	_, err = resolveSinkUpstreamStepSlug(p, len(p.Steps))
	require.ErrorIs(t, err, ErrNilPipeline)
	_, err = resolveSinkUpstreamStepSlug(p, 1)
	require.ErrorIs(t, err, ErrSinkUpstreamRequired)
}

func TestRunnerReplayDiagnosticsMissingSourceOperation(t *testing.T) {
	for _, step := range []pipelinespec.Step{
		{Kind: "query", Slug: "missing"},
		{Kind: "query", Slug: "empty", Query: &pipelinespec.QueryRef{}},
		{Kind: "query", Slug: "conflict", Query: &pipelinespec.QueryRef{OperationRef: "saved", OperationInline: map[string]any{"statement": "SELECT 1"}}},
	} {
		ref, inline, useInline, err := resolveQueryOperationForStep(step)
		require.Error(t, err)
		require.Empty(t, ref)
		require.Nil(t, inline)
		require.False(t, useInline)
	}
}

func TestRunnerReplayDiagnosticsNoSinkMetadataOnSource(t *testing.T) {
	source := fullVisibilityPipeline().Steps[0]
	require.Empty(t, sinkOperationRefForStep(source))
	require.Empty(t, sinkOperationTypeForStep(source))
	require.Empty(t, sinkDataSourceSlugForStep(source))
	require.Equal(t, model.SinkBackendUnknown, sinkBackendForStep(source))
	contract, found, err := (&Runner{}).effectiveSinkInputContract(t.Context(), "acme", source)
	require.NoError(t, err)
	require.False(t, found)
	require.Nil(t, contract)
	require.Equal(t, source, stepWithSinkInputContract(source, incrementalCheckpointRowsContract()))
}
