package http

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	pipelinedrift "github.com/Braidplane/braidplane-core/pkg/pipeline/drift"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func TestBoundMCPValidationResult(t *testing.T) {
	t.Parallel()
	input := &pipelinesvc.PipelineValidationResult{
		Diagnostics: []pipelinesvc.PipelineValidationDiagnostic{{Code: "PIPELINE_CONTRACT_IMPACT_BREAKING", Severity: "error", Message: "Contract changed"}},
		ImpactReport: &pipelinesvc.DriftImpactReport{
			Severity: pipelinedrift.ReportSeverityBreaking,
			Slug:     "contract-impact-catalog-retained",
			Summary:  "Contract changed",
		},
	}
	const history = "validation-catalog-retained"
	small, err := boundMCPValidationResult(input, history)
	require.NoError(t, err)
	require.Equal(t, toAPIPipelineValidationResponse(input), small.PipelineValidationResponse)
	require.False(t, small.DetailsTruncated)
	require.Empty(t, small.ValidationResultSlug)

	input.ImpactReport.Summary = strings.Repeat("<", mcpMaxToolResultBytes)
	full, err := json.Marshal(toAPIPipelineValidationResponse(input))
	require.NoError(t, err)
	require.Greater(t, len(full), mcpMaxToolResultBytes)
	bounded, err := boundMCPValidationResult(input, history)
	require.NoError(t, err)
	require.True(t, bounded.DetailsTruncated)
	require.False(t, bounded.Valid)
	require.Equal(t, input.ImpactReport.Slug, bounded.ImpactReportSlug)
	require.EqualValues(t, history, bounded.ValidationResultSlug)
	require.Equal(t, small.ImpactReport.Severity, bounded.ImpactReport.Severity)
	require.Empty(t, bounded.ImpactReport.Summary)
	require.NotEmpty(t, input.ImpactReport.Summary)
	encoded, err := json.Marshal(bounded)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), mcpMaxToolResultBytes)
}
