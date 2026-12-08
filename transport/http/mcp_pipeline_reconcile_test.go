package http

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	apischema "github.com/Braidplane/braidplane-core/api-schema"
	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
)

func TestMCPReconcileRetainsSourceAndCountsWhenDetailsExceedTheBudget(t *testing.T) {
	commit := strings.Repeat("a", 40)
	result := toAPIPipelineReconcileResponse(nil)
	result.PipelineDir = "pipelines"
	result.Source.Commit = &commit
	result.Summary.Failed = 1
	result.Failures = []api.PipelineReconcileFailure{{Stage: "load", Message: strings.Repeat("x", mcpMaxToolResultBytes)}}
	bounded, retained, err := boundMCPReconcileResult(result)
	require.NoError(t, err)
	require.Greater(t, len(retained), mcpMaxToolResultBytes)
	require.True(t, bounded.DetailsTruncated)
	require.Empty(t, bounded.Failures)
	require.Equal(t, result.Source, bounded.Source)
	require.Equal(t, result.Summary, bounded.Summary)
	payload, err := json.Marshal(bounded)
	require.NoError(t, err)
	schema, err := apischema.MCPObjectSchema("PipelineReconcileMCPResult")
	require.NoError(t, err)
	compiled, err := compileMCPObject(schema)
	require.NoError(t, err)
	require.LessOrEqual(t, len(payload), mcpMaxToolResultBytes)
	require.True(t, validMCPValue(compiled, payload), string(payload))
}
