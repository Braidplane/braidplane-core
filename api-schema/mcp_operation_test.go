package apischema

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/apischema"
	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestMCPProjectorUsesComposedOpenAPIWithoutChangingPublicContracts(t *testing.T) {
	var core, distribution map[string]any
	require.NoError(t, yaml.Unmarshal(Source(), &core))
	require.NoError(t, yaml.Unmarshal([]byte(`
paths:
  /organizations/{slug}/fixture-report:
    x-internal: true
    parameters:
      - name: slug
        in: path
        required: true
        schema: {type: string}
    get:
      operationId: distributionReport
      description: Distribution report fixture
      parameters:
        - name: cursor
          in: query
          schema: {type: string, minLength: 1}
      responses:
        '200':
          description: Synthetic report
          content:
            application/json:
              schema: {$ref: '#/components/schemas/DistributionReport'}
              example: {state: ready, note: null}
components:
  schemas:
    DistributionReport:
      x-internal: true
      type: object
      required: [state, note]
      additionalProperties: false
      properties:
        state: {type: string, enum: [ready]}
        note: {type: string, nullable: true}
`), &distribution))
	require.NoError(t, apischema.MergeManaged(core, distribution))
	composed, err := yaml.Marshal(core)
	require.NoError(t, err)
	projector, err := NewMCPProjector(composed)
	require.NoError(t, err)
	contract, err := projector.Operation("distributionReport", "200")
	require.NoError(t, err)
	require.Equal(t, "GET", contract.Method)
	require.Equal(t, "/organizations/{slug}/fixture-report", contract.Path)
	require.Equal(t, "Distribution report fixture", contract.Description)
	input := compileExport(t, contract.InputSchema)
	require.NoError(t, input.Validate(map[string]any{"query": map[string]any{"cursor": "fixture"}}))
	require.Error(t, input.Validate(map[string]any{"path": map[string]any{"slug": "tenant"}}))
	output := compileExport(t, contract.OutputSchema)
	require.NoError(t, output.Validate(contract.Responses[0].Example))
	require.Error(t, output.Validate(map[string]any{"state": "ready"}))
	require.NotContains(t, string(contract.OutputSchema), "x-internal")

	public, err := MCPOperationSchema("getProject", "200")
	require.NoError(t, err)
	composedPublic, err := projector.Operation("getProject", "200")
	require.NoError(t, err)
	require.Equal(t, public, composedPublic)
	_, err = MCPOperationSchema("distributionReport", "200")
	require.ErrorContains(t, err, "unknown public OpenAPI operation")
	publicOnly, err := newMCPProjector(composed, false)
	require.NoError(t, err)
	_, err = publicOnly.Operation("distributionReport", "200")
	require.ErrorContains(t, err, "unknown public OpenAPI operation")

	paths := core["paths"].(map[string]any)
	paths["/duplicate-fixture"] = paths["/organizations/{slug}/fixture-report"]
	duplicate, err := yaml.Marshal(core)
	require.NoError(t, err)
	_, err = NewMCPProjector(duplicate)
	require.ErrorContains(t, err, `duplicate OpenAPI operation ID "distributionReport"`)
}

func TestMCPProjectorRejectsInternalSchemaUnderPublicOperation(t *testing.T) {
	projector, err := NewMCPProjector([]byte(`
openapi: 3.0.4
paths:
  /fixture-report:
    get:
      operationId: publicReport
      responses:
        '200':
          description: Synthetic report
          content:
            application/json:
              schema: {$ref: '#/components/schemas/DistributionReport'}
components:
  schemas:
    DistributionReport:
      x-internal: true
      type: object
`))
	require.NoError(t, err)
	_, err = projector.Operation("publicReport", "200")
	require.ErrorContains(t, err, "internal MCP schema requires an explicit internal operation")
}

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

func TestMCPCompilationSchemaValidatesProjectionRootShape(t *testing.T) {
	contract, err := MCPOperationSchema("compilePipelineVersion", "200")
	require.NoError(t, err)
	schema := compileExport(t, contract.InputSchema)
	for _, test := range []struct {
		representation, rootShape string
		valid                     bool
	}{
		{"json", "object", true},
		{"json", "array", true},
		{"json", "", false},
		{"rows", "", true},
		{"rows", "object", false},
		{"csv", "", true},
		{"csv", "array", false},
	} {
		t.Run(test.representation+"/"+test.rootShape, func(t *testing.T) {
			mapping := map[string]any{"id": "fixture/v1", "representation": test.representation, "types": []any{"object"}}
			if test.rootShape != "" {
				mapping["root_shape"] = test.rootShape
			}
			input := map[string]any{
				"path": map[string]any{"project_slug": "visible", "pipeline_slug": "catalog", "spec_hash": strings.Repeat("a", 64)},
				"body": map[string]any{"projection": map[string]any{"inputs": []any{map[string]any{
					"contract_slug": "orders", "revision_slug": "v1", "schema_object_id": "row",
					"digest": "sha256:" + strings.Repeat("b", 64), "mapping": mapping,
				}}}},
			}
			if test.valid {
				require.NoError(t, schema.Validate(input))
			} else {
				require.Error(t, schema.Validate(input))
			}
		})
	}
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
	value["original"] = "AA=="
	require.NoError(t, output.Validate(value))
	value["original"] = "AB=="
	require.Error(t, output.Validate(value))
}

func TestMCPDriftImpactValuesAllowIntegersAndFractions(t *testing.T) {
	schema, err := MCPObjectSchema("DriftImpactReportPreview")
	require.NoError(t, err)
	validate := compileExport(t, schema)
	change := map[string]any{
		"kind": "changed", "path": "quantity", "before": 1, "after": 1.5,
		"severity": "warning", "reason_code": "synthetic_change",
	}
	require.NoError(t, validate.Validate(map[string]any{
		"severity": "warning", "summary": "Synthetic report",
		"changes": []any{change}, "impacts": []any{},
	}))
}

func TestMCPQueryParameterOmissionLeavesRESTSourceIntact(t *testing.T) {
	rest, err := MCPOperationSchema("listSecurityAuditEvents", "200")
	require.NoError(t, err)
	require.Contains(t, string(rest.InputSchema), `"request_id"`)
	projected, err := MCPOperationSchema("listSecurityAuditEvents", "200", MCPFieldOmission{QueryParameter: "request_id"})
	require.NoError(t, err)
	require.NotContains(t, string(projected.InputSchema), `"request_id"`)
	require.Contains(t, string(projected.InputSchema), `"entity_slug"`)
	_, err = MCPOperationSchema("listSecurityAuditEvents", "200", MCPFieldOmission{QueryParameter: "fixture-absent"})
	require.ErrorContains(t, err, "cannot omit optional MCP query parameter")
}

func TestMCPCachedSchemaRetainsDiscriminatedResult(t *testing.T) {
	contract, err := MCPOperationSchema("introspectDataSourceSchema", "200")
	require.NoError(t, err)
	output := compileExport(t, contract.OutputSchema)
	require.Len(t, contract.Responses[0].Examples, 3)
	for _, example := range contract.Responses[0].Examples {
		require.NotEmpty(t, example.Summary)
		require.NoError(t, output.Validate(example.Value), example.Name)
	}
	require.Error(t, output.Validate(map[string]any{"schema_type": "sql", "operations": []any{}}))
	require.Error(t, output.Validate(nil))
}

func TestMCPNamedExampleRequiresValue(t *testing.T) {
	doc := mcpDocument{}
	var media mcpMedia
	require.NoError(t, yaml.Unmarshal([]byte("examples: {nullExample: {value: null}}"), &media))
	examples, err := doc.namedMCPExamples(media)
	require.NoError(t, err)
	require.Equal(t, []MCPNamedExample{{Name: "nullExample", Value: nil}}, examples)

	var missingValue mcpMedia
	require.NoError(t, yaml.Unmarshal([]byte("examples: {summaryOnly: {summary: Example}}"), &missingValue))
	_, err = doc.namedMCPExamples(missingValue)
	require.ErrorContains(t, err, `MCP example "summaryOnly" requires an inline value`)
}

func TestMCPHTTPAcknowledgementRequiresScalarValue(t *testing.T) {
	raw, err := MCPObjectSchema("HTTPAcknowledgementCheck")
	require.NoError(t, err)
	schema := compileExport(t, raw)
	for _, value := range []any{"ok", true, 1.5, json.Number("1e309")} {
		require.NoError(t, schema.Validate(map[string]any{"path": "status", "equals": value}))
	}
	for _, value := range []any{nil, map[string]any{}, []any{}} {
		require.Error(t, schema.Validate(map[string]any{"path": "status", "equals": value}))
	}

	rest, err := openapi3.NewLoader().LoadFromData(Source())
	require.NoError(t, err)
	require.NoError(t, rest.Components.Schemas["HTTPAcknowledgementCheck"].Value.VisitJSON(map[string]any{
		"path": "status", "equals": json.Number("1e309"),
	}))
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
	contract, err := doc.projectMCPOperation(operation, nil, "204", mcpResultMapping{}, false, nil, false)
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
	_, err = doc.projectMCPOperation(operation, nil, "204", mcpResultMapping{}, false, nil, false)
	require.ErrorContains(t, err, "duplicate parameter")
	operation.Parameters = operation.Parameters[:2]
	operation.Responses["200"] = mcpResponse{Content: map[string]mcpMedia{"text/csv": {}}}
	_, err = doc.projectMCPOperation(operation, nil, "204", mcpResultMapping{}, false, nil, false)
	require.ErrorContains(t, err, "unmapped success response")
	delete(operation.Responses, "204")
	_, err = doc.projectMCPOperation(operation, nil, "200", mcpResultMapping{}, false, nil, false)
	require.ErrorContains(t, err, "reviewed media mapping")
}

func TestMCPArrayOperationSchema(t *testing.T) {
	_, err := MCPOperationSchema("listNotificationConnections", "200")
	require.ErrorContains(t, err, "requires a reviewed MCP result object")

	contract, err := MCPArrayOperationSchema("listNotificationConnections", "200", "connections")
	require.NoError(t, err)
	require.Contains(t, string(contract.OutputSchema), `"required":["connections"]`)
	require.Contains(t, string(contract.OutputSchema), `"type":"array"`)
	_, err = MCPArrayOperationSchema("listProjects", "200", "connections")
	require.ErrorContains(t, err, "no longer matches the reviewed array result")
}

func TestMCPTextOperationSchema(t *testing.T) {
	const id = "exportSecurityAuditEvents"
	_, err := MCPOperationSchema(id, "200")
	require.ErrorContains(t, err, "requires a reviewed media mapping")
	_, err = MCPTextOperationSchema(id, "200", "text/plain", "csv")
	require.ErrorContains(t, err, "requires a reviewed media mapping")

	contract, err := MCPTextOperationSchema(id, "200", "text/csv", "csv", MCPFieldOmission{QueryParameter: "request_id"})
	require.NoError(t, err)
	require.Equal(t, []string{"text/csv"}, contract.Responses[0].MediaTypes)
	require.NotContains(t, string(contract.InputSchema), `"request_id"`)
	output := compileExport(t, contract.OutputSchema)
	require.NoError(t, output.Validate(map[string]any{"csv": "event_slug\nsynthetic-event\n"}))
	require.Error(t, output.Validate(map[string]any{"csv": []any{"synthetic-event"}}))
	require.Error(t, output.Validate(map[string]any{}))
}

func TestMCPDriftImpactValuesAcceptIntegersAndFractions(t *testing.T) {
	contract, err := MCPOperationSchema("getDriftImpactReport", "200")
	require.NoError(t, err)
	var output map[string]any
	require.NoError(t, json.Unmarshal(contract.OutputSchema, &output))
	valueSchema := map[string]any{"$defs": output["$defs"], "$ref": "#/$defs/DriftImpactValue"}
	raw, err := json.Marshal(valueSchema)
	require.NoError(t, err)
	value := compileExport(t, raw)
	require.NoError(t, value.Validate(json.Number("42")))
	require.NoError(t, value.Validate(json.Number("4.2")))
}

func TestMCPOptionalOperationResult(t *testing.T) {
	_, err := MCPOperationSchema("getProjectRepositorySetup", "200")
	require.ErrorContains(t, err, "unmapped success response 204")

	contract, err := MCPOptionalOperationResult("getProjectRepositorySetup", "200",
		MCPFieldOmission{Component: "ProjectRepositorySetup", Property: "authorization_url"})
	require.NoError(t, err)
	require.Contains(t, string(contract.OutputSchema), `"anyOf"`)
	require.NotContains(t, string(contract.OutputSchema), `"authorization_url"`)
	_, err = MCPOptionalOperationResult("listProjects", "200")
	require.ErrorContains(t, err, "requires a separate content-free 204 response")
}

func TestMCPProviderRepositorySelectionRequiresProviderConfig(t *testing.T) {
	contract, err := MCPOperationSchema("selectDataSourceProviderRepository", "200")
	require.NoError(t, err)
	validate := compileExport(t, contract.OutputSchema)
	response := map[string]any{
		"organization_gitlab_connection": true, "slug": "fixture-source", "name": "Fixture source",
		"type": "gitlab", "is_active": true, "read_only": true, "schema_status": "ready",
		"schema":     map[string]any{"schema_type": "file", "type": "gitlab", "files": []any{}},
		"created_at": "2025-01-02T00:00:00Z", "updated_at": "2025-01-02T00:00:00Z",
		"config": map[string]any{},
	}
	require.Error(t, validate.Validate(response))
	response["config"] = map[string]any{"repository": map[string]any{
		"id": "42", "name": "fixture", "full_name": "tenant/fixture", "web_url": "https://gitlab.example.test/tenant/fixture",
	}}
	require.NoError(t, validate.Validate(response))
}
