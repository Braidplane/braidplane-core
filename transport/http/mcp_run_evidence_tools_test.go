package http

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/stretchr/testify/require"
)

func TestMCPRunEvidenceFitsResultBudget(t *testing.T) {
	decisions := make([]api.PipelineCompletionDecision, 100)
	for index := range decisions {
		decisions[index] = api.PipelineCompletionDecision{
			TriggerSlug:              fmt.Sprintf("%03d-%s", index, strings.Repeat("x", 96)),
			RootRunSlug:              strings.Repeat("a", 100),
			FinalAttemptRunSlug:      strings.Repeat("b", 100),
			UpstreamPipelineSlug:     strings.Repeat("c", 100),
			DownstreamPipelineSlug:   strings.Repeat("d", 100),
			SelectedVersionHash:      new(strings.Repeat("e", 64)),
			SelectedResolutionDigest: new(strings.Repeat("f", 64)),
		}
	}
	selected := api.PipelineRunCompletion{
		RootRunSlug: "selected",
		Attempts:    []api.PipelineCompletionAttempt{{RunSlug: "selected"}},
		Children:    decisions,
	}
	checkSize := func(t *testing.T, value any) {
		t.Helper()
		encoded, err := json.Marshal(value)
		require.NoError(t, err)
		require.LessOrEqual(t, len(encoded), mcpMaxToolResultBytes)
	}

	t.Run("completion keeps the attempts and a prefix of wide fan-out", func(t *testing.T) {
		result := selected
		require.NoError(t, boundMCPRunCompletion(&result))
		require.NotNil(t, result.Truncated)
		require.True(t, *result.Truncated)
		require.Equal(t, selected.Attempts, result.Attempts)
		require.NotEmpty(t, result.Children)
		require.Less(t, len(result.Children), len(decisions))
		require.Equal(t, decisions[:len(result.Children)], result.Children)
		checkSize(t, result)
	})

	t.Run("graph keeps the selected run when its decisions exceed the budget", func(t *testing.T) {
		result := api.PipelineRunConnected{
			SelectedRunSlug: "selected",
			Nodes: []api.PipelineConnectedRun{
				{PipelineSlug: "pipeline", Completion: selected},
				{PipelineSlug: "pipeline", Completion: api.PipelineRunCompletion{RootRunSlug: "other"}},
			},
		}
		require.NoError(t, boundMCPConnectedRuns(&result))
		require.True(t, result.Truncated)
		require.Len(t, result.Nodes, 1)
		completion := result.Nodes[0].Completion
		require.Equal(t, result.SelectedRunSlug, completion.RootRunSlug)
		require.NotNil(t, completion.Truncated)
		require.True(t, *completion.Truncated)
		require.Equal(t, selected.Attempts, completion.Attempts)
		require.NotEmpty(t, completion.Children)
		require.Less(t, len(completion.Children), len(decisions))
		checkSize(t, result)
	})

	t.Run("graph keeps complete leading nodes when they fit", func(t *testing.T) {
		small := selected
		small.Children = decisions[:20]
		nodes := make([]api.PipelineConnectedRun, 40)
		for index := range nodes {
			nodes[index] = api.PipelineConnectedRun{PipelineSlug: "pipeline", Completion: small}
		}
		result := api.PipelineRunConnected{SelectedRunSlug: "selected", Nodes: nodes}
		require.NoError(t, boundMCPConnectedRuns(&result))
		require.True(t, result.Truncated)
		require.NotEmpty(t, result.Nodes)
		require.Less(t, len(result.Nodes), len(nodes))
		require.Equal(t, nodes[:len(result.Nodes)], result.Nodes)
		checkSize(t, result)
	})
}

func TestMCPRunDetailKeepsFailureWhenDiagnosticsExceedBudget(t *testing.T) {
	checks := make([]api.PipelineRunStructuralCheck, 400)
	for index := range checks {
		checks[index].Id = fmt.Sprintf("check-%d", index)
	}
	detail := api.PipelineRunRecord{Timeline: api.PipelineRunTimeline{
		Failure:          &api.PipelineRunFailureContext{Error: "The run failed."},
		StructuralChecks: &checks,
	}}
	originalCount := len(checks)
	before, err := json.Marshal(detail)
	require.NoError(t, err)
	require.Greater(t, len(before), mcpMaxToolResultBytes)
	require.NoError(t, boundMCPRunDetail(&detail))
	require.NotNil(t, detail.DiagnosticsTruncated)
	require.True(t, *detail.DiagnosticsTruncated)
	require.NotEmpty(t, *detail.Timeline.StructuralChecks)
	require.Less(t, len(*detail.Timeline.StructuralChecks), originalCount)
	require.Equal(t, "check-0", (*detail.Timeline.StructuralChecks)[0].Id)
	require.Equal(t, "The run failed.", detail.Timeline.Failure.Error)
	after, err := json.Marshal(detail)
	require.NoError(t, err)
	require.LessOrEqual(t, len(after), mcpMaxToolResultBytes)
}

func TestMCPRunDetailKeepsFailureWhenCompositionExceedsBudget(t *testing.T) {
	pins := make([]api.PipelineContractPinInspection, 4000)
	detail := api.PipelineRunRecord{
		Metadata: api.PipelineRunMetadata{RunSlug: "selected"},
		Timeline: api.PipelineRunTimeline{Failure: &api.PipelineRunFailureContext{Error: "The run failed."}},
		Composition: &api.PipelineRunCompositionInspection{
			CompiledPlanDigest: new("compiled-plan"), Pins: pins,
			Operations: make([]api.PipelineOperationInspection, 4000),
			Targets:    make([]api.PipelineTargetInspection, 4000),
		},
	}
	encoded, err := json.Marshal(detail)
	require.NoError(t, err)
	require.Greater(t, len(encoded), mcpMaxToolResultBytes)
	require.NoError(t, boundMCPRunDetail(&detail))
	require.True(t, *detail.DiagnosticsTruncated)
	require.Equal(t, "selected", detail.Metadata.RunSlug)
	require.Equal(t, "The run failed.", detail.Timeline.Failure.Error)
	require.Equal(t, "compiled-plan", *detail.Composition.CompiledPlanDigest)
	require.NotEmpty(t, detail.Composition.Pins)
	require.Less(t, len(detail.Composition.Pins), len(pins))
	encoded, err = json.Marshal(detail)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), mcpMaxToolResultBytes)
}

func TestMCPRunBoundsReceiptEvidenceWithoutDroppingFailure(t *testing.T) {
	steps := make([]api.PostgresRecoveryStep, 2000)
	for i := range steps {
		steps[i] = api.PostgresRecoveryStep{Step: fmt.Sprintf("step-%d", i), State: "blocked", Guidance: "Check the destination before retrying."}
	}
	detail := api.PipelineRunRecord{PostgresRecovery: &steps, Timeline: api.PipelineRunTimeline{Failure: &api.PipelineRunFailureContext{Error: "Verification failed."}}}
	require.NoError(t, boundMCPRunDetail(&detail))
	require.Equal(t, new(true), detail.DiagnosticsTruncated)
	require.Equal(t, "Verification failed.", detail.Timeline.Failure.Error)
	require.NotEmpty(t, *detail.PostgresRecovery)
	require.Less(t, len(*detail.PostgresRecovery), 2000)
	encoded, err := json.Marshal(detail)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), mcpMaxToolResultBytes)
}
