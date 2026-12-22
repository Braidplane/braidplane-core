package views

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestCatalogShowsLatestFailureRegardlessOfRunOrder(t *testing.T) {
	t.Parallel()
	failure := "  Destination unavailable  "
	older := api.PipelineRunMetadata{PipelineSlug: "daily", RunSlug: "z", StartedAt: time.Unix(1, 0), Status: api.PipelineRunMetadataStatusSucceeded}
	newer := api.PipelineRunMetadata{PipelineSlug: "daily", RunSlug: "a", StartedAt: time.Unix(2, 0), Status: api.PipelineRunMetadataStatusFailed, ErrorSummary: &failure}
	for _, runs := range [][]api.PipelineRunMetadata{{older, newer, {}}, {newer, older}} {
		latest := PipelineLatestRunsByPipeline(runs)
		require.Len(t, latest, 1)
		latest["draft"] = PipelineLatestRunSummary{Status: api.PipelineRunMetadataStatusFailed}
		latest["deployed"] = PipelineLatestRunSummary{Status: api.PipelineRunMetadataStatusFailed}
		rows := PipelineCatalogRows(
			[]api.PipelineRef{{Slug: "daily"}, {Slug: "draft", HasDraft: true}, {Slug: "deployed"}, {Slug: "idle"}},
			map[string][]PipelineDeploymentBadge{"deployed": {{EnvironmentSlug: "dev"}}},
			latest, PipelineCatalogFilters{DraftState: "none", DeploymentState: "not_deployed", RunStatus: "failed"},
		)
		require.Len(t, rows, 1)
		require.Equal(t, "daily", rows[0].Pipeline.Slug)
		require.Equal(t, "a", rows[0].LatestRun.RunSlug)
		require.Equal(t, "Destination unavailable", pipelineLatestRunErrorLabel(rows[0].LatestRun))
	}
}

func TestDeploymentComparisonRequiresBothVersionPointers(t *testing.T) {
	t.Parallel()
	hash := "current"
	pipeline := &api.Pipeline{CurrentVersionSpecHash: &hash}
	deployment := &api.PipelineDeployment{CurrentVersionSpecHash: hash}
	require.Equal(t, "Canonical version unavailable", pipelineDeploymentCanonicalComparisonLabel(nil, deployment))
	require.Equal(t, "No deployed version selected", pipelineDeploymentCanonicalComparisonLabel(pipeline, nil))
	require.Equal(t, "Matches current canonical version", pipelineDeploymentCanonicalComparisonLabel(pipeline, deployment))
	deployment.CurrentVersionSpecHash = "older"
	require.Equal(t, "Differs from current canonical version", pipelineDeploymentCanonicalComparisonLabel(pipeline, deployment))
	require.Equal(t, "No previous pointer recorded", pipelineDeploymentPreviousVersionLabel(deployment))
	require.Equal(t, "actor", pipelineDeploymentActorLabel(deployment))
	require.Equal(t, "-", pipelineDeploymentActorLabel(nil))
}

func TestValidationSummaryDistinguishesUncodedDiagnostics(t *testing.T) {
	t.Parallel()
	require.Equal(t, "No diagnostics returned.", pipelineValidationDiagnosticSummary(nil))
	require.Equal(t, "Diagnostic returned.", pipelineValidationDiagnosticSummary([]api.PipelineValidationDiagnostic{{Code: " "}}))
	require.Equal(t, "API validation", pipelineValidationSourceLabel("api"))
	require.Equal(t, "execution preflight", pipelineValidationSourceLabel("execute"))
	require.Equal(t, "validation", pipelineValidationSourceLabel(""))
	require.Equal(t, "-", pipelineValidationSpecHashLabel(nil))
	short := " abc "
	require.Equal(t, "abc", pipelineValidationSpecHashLabel(&short))
	expected, actual := api.DataSourceTypePostgres, api.DataSourceTypeMysql
	require.Equal(t,
		[]PipelineValidationContextRow{{Label: "Expected type", Value: "postgres"}, {Label: "Actual type", Value: "mysql"}},
		pipelineValidationDiagnosticContextRows(api.PipelineValidationDiagnostic{ExpectedDataSourceType: &expected, DataSourceType: &actual}),
	)
}
