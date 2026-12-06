package apischema

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMCPOperationSchemaExamples(t *testing.T) {
	project, err := MCPOperationSchema("getProject", "200")
	require.NoError(t, err)
	input := compileExport(t, project.InputSchema)
	require.NoError(t, input.Validate(map[string]any{"path": map[string]any{"project_slug": "pipeline-project"}}))
	require.Error(t, input.Validate(map[string]any{"path": map[string]any{"slug": "tenant", "project_slug": "pipeline-project"}}))
	require.Error(t, input.Validate(map[string]any{"path": map[string]any{"project_slug": nil}}))
	require.NoError(t, compileExport(t, project.OutputSchema).Validate(project.Responses[0].Example))

	update, err := MCPOperationSchema("updateOrganization", "204")
	require.NoError(t, err)
	require.NoError(t, compileExport(t, update.InputSchema).Validate(map[string]any{"body": update.BodyExample}))
	require.Error(t, compileExport(t, update.InputSchema).Validate(map[string]any{}))
	require.NoError(t, compileExport(t, update.OutputSchema).Validate(map[string]any{}))
	require.Error(t, compileExport(t, update.OutputSchema).Validate(map[string]any{"leaked": true}))
	_, err = MCPOperationSchema("getProject", "200", MCPFieldOmission{Component: "Project", Property: "pipeline_backend"})
	require.ErrorContains(t, err, "cannot omit required")
	_, err = MCPOperationSchema("managedOperation", "200")
	require.ErrorContains(t, err, "unknown public OpenAPI operation")
}

func TestMCPArtifactSchemaValidatesBase64(t *testing.T) {
	contract, err := MCPOperationSchema("getODCSArtifact", "200")
	require.NoError(t, err)
	output := compileExport(t, contract.OutputSchema)
	value := map[string]any{
		"contract_slug": "orders", "revision_slug": "v1", "path": "orders.json",
		"format": "json", "digest": "fixture-digest", "artifact_digest": "fixture-original-digest",
		"source_repo": "https://git.example.test/orders", "commit": "fixture-commit", "original": "e30=",
	}
	require.NoError(t, output.Validate(value))
	value["original"] = "raw bytes, not base64"
	require.Error(t, output.Validate(value))
}

func TestMCPParameterLocationsAndResponseVariants(t *testing.T) {
	doc := mcpDocument{}
	doc.Components.Parameters = map[string]mcpParameter{
		"Selector": {Name: "selector", In: "path", Required: true, Schema: map[string]any{"type": "string"}},
	}
	operation := mcpOperation{
		Parameters: []mcpParameter{
			{Ref: "#/components/parameters/Selector"},
			{Name: "selector", In: "query", Required: true, Schema: map[string]any{"type": "integer"}},
		},
		RequestBody: &mcpRequestBody{Required: true, Content: map[string]mcpMedia{
			"application/json": {Schema: mcpObject(map[string]any{"selector": map[string]any{"type": "boolean"}}, []string{"selector"})},
		}},
		Responses: map[string]mcpResponse{
			"204": {Description: "No content"},
			"404": {Description: "Missing", Content: map[string]mcpMedia{"text/plain": {}}},
		},
	}
	contract, err := doc.projectMCPOperation(operation, nil, "204", nil)
	require.NoError(t, err)
	require.Equal(t, []string{"text/plain"}, contract.Responses[1].MediaTypes)
	schema := compileExport(t, contract.InputSchema)
	require.NoError(t, schema.Validate(map[string]any{
		"path":  map[string]any{"selector": "path"},
		"query": map[string]any{"selector": 10},
		"body":  map[string]any{"selector": true},
	}))
	require.Error(t, schema.Validate(map[string]any{"selector": "collapsed"}))

	operation.Parameters = append(operation.Parameters, operation.Parameters[0])
	_, err = doc.projectMCPOperation(operation, nil, "204", nil)
	require.ErrorContains(t, err, "duplicate parameter")
	operation.Parameters = operation.Parameters[:2]
	operation.Responses["200"] = mcpResponse{Content: map[string]mcpMedia{"text/csv": {}}}
	_, err = doc.projectMCPOperation(operation, nil, "204", nil)
	require.ErrorContains(t, err, "unmapped success response")
	delete(operation.Responses, "204")
	_, err = doc.projectMCPOperation(operation, nil, "200", nil)
	require.ErrorContains(t, err, "reviewed media mapping")
}
