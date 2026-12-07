package apischema

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"gopkg.in/yaml.v3"
)

type mcpDocument struct {
	OpenAPI    string
	Paths      map[string]map[string]yaml.Node
	Components struct {
		Schemas       map[string]map[string]any
		Parameters    map[string]mcpParameter
		RequestBodies map[string]mcpRequestBody `yaml:"requestBodies"`
		Responses     map[string]mcpResponse
		Examples      map[string]mcpExample
	}
	internal bool
}

// MCPProjector derives operation contracts from one OpenAPI 3.0.4 document.
type MCPProjector struct {
	doc             mcpDocument
	operations      map[string]mcpOperationLocation
	includeInternal bool
}

type mcpOperationLocation struct {
	method, path string
	node         yaml.Node
	parameters   yaml.Node
	internal     bool
}

type mcpOperation struct {
	ID          string `yaml:"operationId"`
	Summary     string
	Description string
	Parameters  []mcpParameter
	RequestBody *mcpRequestBody `yaml:"requestBody"`
	Responses   map[string]mcpResponse
}

type mcpParameter struct {
	Ref         string `yaml:"$ref"`
	Name        string
	In          string
	Description string
	Required    bool
	Schema      map[string]any
	Example     any
}

type mcpRequestBody struct {
	Ref      string `yaml:"$ref"`
	Required bool
	Content  map[string]mcpMedia
}

type mcpResponse struct {
	Ref         string `yaml:"$ref"`
	Description string
	Content     map[string]mcpMedia
}

type mcpMedia struct {
	Schema   map[string]any
	Example  any
	Examples map[string]mcpExample
}

type mcpExample struct {
	Ref         string `yaml:"$ref"`
	ExternalURL string `yaml:"externalValue"`
	Summary     string
	Value       yaml.Node
}

type MCPNamedExample struct {
	Name    string `json:"name"`
	Summary string `json:"summary,omitempty"`
	Value   any    `json:"value"`
}

type MCPOperationContract struct {
	Method       string                `json:"method"`
	Path         string                `json:"path"`
	Description  string                `json:"description"`
	InputSchema  json.RawMessage       `json:"inputSchema"`
	OutputSchema json.RawMessage       `json:"outputSchema"`
	BodyExample  any                   `json:"bodyExample,omitempty"`
	BodyExamples []MCPNamedExample     `json:"bodyExamples,omitempty"`
	Responses    []MCPResponseContract `json:"responses"`
}

type MCPResponseContract struct {
	Status      string            `json:"status"`
	Description string            `json:"description"`
	MediaTypes  []string          `json:"mediaTypes,omitempty"`
	Example     any               `json:"example,omitempty"`
	Examples    []MCPNamedExample `json:"examples,omitempty"`
}

// MCPFieldOmission removes an optional field from the delegated contract.
type MCPFieldOmission struct {
	Component, Property string
	FromInput           bool
	QueryParameter      string
}

type mcpResultMapping struct {
	field, mediaType string
}

// MCPOperationSchema projects one reviewed operation from the public OpenAPI source.
// For tenant operations, the transport supplies the organization from the access grant.
func MCPOperationSchema(operationID, successStatus string, omissions ...MCPFieldOmission) (MCPOperationContract, error) {
	projector, err := mcpSource()
	if err != nil {
		return MCPOperationContract{}, err
	}
	return projector.Operation(operationID, successStatus, omissions...)
}

// MCPArrayOperationSchema wraps a reviewed top-level REST array for MCP structuredContent.
func MCPArrayOperationSchema(operationID, successStatus, field string) (MCPOperationContract, error) {
	projector, err := mcpSource()
	if err != nil {
		return MCPOperationContract{}, err
	}
	return projector.operation(operationID, successStatus, mcpResultMapping{field: field}, false, nil)
}

// MCPTextOperationSchema wraps a reviewed text response for MCP structuredContent.
func MCPTextOperationSchema(operationID, successStatus, mediaType, field string, omissions ...MCPFieldOmission) (MCPOperationContract, error) {
	if field == "" || !strings.HasPrefix(mediaType, "text/") {
		return MCPOperationContract{}, xerror.Unexpected().Detail("MCP text mapping requires a text media type and result field")
	}
	projector, err := mcpSource()
	if err != nil {
		return MCPOperationContract{}, err
	}
	return projector.operation(operationID, successStatus, mcpResultMapping{field: field, mediaType: mediaType}, false, omissions)
}

// MCPOptionalOperationResult projects a REST object response and an explicitly mapped empty 204.
func MCPOptionalOperationResult(operationID, successStatus string, omissions ...MCPFieldOmission) (MCPOperationContract, error) {
	projector, err := mcpSource()
	if err != nil {
		return MCPOperationContract{}, err
	}
	return projector.operation(operationID, successStatus, mcpResultMapping{}, true, omissions)
}

// NewMCPProjector binds the conversion to a supplied OpenAPI document. An
// operation or path marked x-internal can use internal schema components and
// stays local to this projector. The caller selects operations for its catalog.
func NewMCPProjector(source []byte) (*MCPProjector, error) {
	return newMCPProjector(source, true)
}

func newMCPProjector(source []byte, includeInternal bool) (*MCPProjector, error) {
	var doc mcpDocument
	if err := yaml.Unmarshal(source, &doc); err != nil {
		return nil, xerror.Wrapf("read MCP OpenAPI source: %w", err)
	}
	if doc.OpenAPI != "3.0.4" {
		return nil, xerror.Unexpected().Detailf("unsupported MCP OpenAPI dialect %q", doc.OpenAPI)
	}
	operations := make(map[string]mcpOperationLocation, len(doc.Paths))
	for _, path := range slices.Sorted(maps.Keys(doc.Paths)) {
		item := doc.Paths[path]
		var internal bool
		if marker, found := item["x-internal"]; found {
			if err := marker.Decode(&internal); err != nil {
				return nil, xerror.Wrapf("read MCP path %s: %w", path, err)
			}
		}
		for _, method := range []string{"get", "post", "put", "patch", "delete", "head", "options", "trace"} {
			node, ok := item[method]
			if !ok {
				continue
			}
			var id struct {
				ID       string `yaml:"operationId"`
				Internal bool   `yaml:"x-internal"`
			}
			if err := node.Decode(&id); err != nil {
				return nil, xerror.Wrapf("read MCP operation %s %s: %w", method, path, err)
			}
			if id.ID == "" {
				continue
			}
			if _, duplicate := operations[id.ID]; duplicate {
				return nil, xerror.Unexpected().Detailf("duplicate OpenAPI operation ID %q", id.ID)
			}
			operations[id.ID] = mcpOperationLocation{
				method: strings.ToUpper(method), path: path, node: node,
				parameters: item["parameters"], internal: internal || id.Internal,
			}
		}
	}
	return &MCPProjector{doc: doc, operations: operations, includeInternal: includeInternal}, nil
}

// Operation projects a selected operation with its reviewed schema omissions.
func (p *MCPProjector) Operation(operationID, successStatus string, omissions ...MCPFieldOmission) (MCPOperationContract, error) {
	return p.operation(operationID, successStatus, mcpResultMapping{}, false, omissions)
}

func (p *MCPProjector) operation(operationID, successStatus string, result mcpResultMapping, optionalResult bool, omissions []MCPFieldOmission) (MCPOperationContract, error) {
	location, found := p.operations[operationID]
	if !p.includeInternal && (!found || location.internal) {
		return MCPOperationContract{}, xerror.Unexpected().Detailf("unknown public OpenAPI operation %q", operationID)
	}
	if !found {
		return MCPOperationContract{}, xerror.Unexpected().Detailf("unknown OpenAPI operation %q", operationID)
	}
	var operation mcpOperation
	if err := location.node.Decode(&operation); err != nil {
		return MCPOperationContract{}, err
	}
	var inherited []mcpParameter
	if location.parameters.Kind != 0 {
		if err := location.parameters.Decode(&inherited); err != nil {
			return MCPOperationContract{}, err
		}
	}
	doc := p.doc
	doc.internal = location.internal
	const tenantPath = "/organizations/{slug}"
	scopedOrganization := location.path == tenantPath || strings.HasPrefix(location.path, tenantPath+"/")
	contract, err := doc.projectMCPOperation(operation, inherited, successStatus, result, optionalResult, omissions, scopedOrganization)
	if err != nil {
		return MCPOperationContract{}, xerror.Wrapf("project MCP operation %s: %w", operationID, err)
	}
	contract.Method, contract.Path = location.method, location.path
	return contract, nil
}

func (doc mcpDocument) projectMCPOperation(operation mcpOperation, inherited []mcpParameter, successStatus string, result mcpResultMapping, optionalResult bool, omissions []MCPFieldOmission, scopedOrganization bool) (MCPOperationContract, error) {
	parameters := map[string]mcpParameter{}
	for _, group := range [][]mcpParameter{inherited, operation.Parameters} {
		seen := map[string]bool{}
		for _, p := range group {
			p, err := resolveMCPRef(p, p.Ref, "parameters", doc.Components.Parameters)
			if err != nil {
				return MCPOperationContract{}, err
			}
			key := p.In + "." + p.Name
			if p.Name == "" || seen[key] || p.Schema == nil {
				return MCPOperationContract{}, xerror.Unexpected().Detailf("invalid or duplicate parameter %q", key)
			}
			seen[key], parameters[key] = true, p
		}
	}

	for _, omission := range omissions {
		if omission.QueryParameter == "" {
			continue
		}
		key := "query." + omission.QueryParameter
		parameter, ok := parameters[key]
		if !ok || parameter.Required {
			return MCPOperationContract{}, xerror.Unexpected().Detailf("cannot omit optional MCP query parameter %q", omission.QueryParameter)
		}
		delete(parameters, key)
	}

	contract := MCPOperationContract{Description: operation.Description}
	if contract.Description == "" {
		contract.Description = operation.Summary
	}
	fields := map[string]any{}
	required := []string{}
	for _, location := range []string{"path", "query"} {
		props := map[string]any{}
		names := []string{}
		for _, key := range slices.Sorted(maps.Keys(parameters)) {
			p := parameters[key]
			if (scopedOrganization && key == "path.slug") || p.In != location {
				continue
			}
			schema := p.Schema
			if p.Description != "" || p.Example != nil {
				schema = map[string]any{"allOf": []any{p.Schema}}
				if p.Description != "" {
					schema["description"] = p.Description
				}
				if p.Example != nil {
					schema["example"] = p.Example
				}
			}
			props[p.Name] = schema
			if p.Required {
				names = append(names, p.Name)
			}
		}
		if len(props) > 0 {
			fields[location] = mcpObject(props, names)
			if len(names) > 0 {
				required = append(required, location)
			}
		}
	}
	for _, p := range parameters {
		if p.In != "path" && p.In != "query" {
			return MCPOperationContract{}, xerror.Unexpected().Detailf("parameter %q requires a reviewed %s mapping", p.Name, p.In)
		}
	}
	if operation.RequestBody != nil {
		body, err := resolveMCPRef(*operation.RequestBody, operation.RequestBody.Ref, "requestBodies", doc.Components.RequestBodies)
		if err != nil {
			return MCPOperationContract{}, err
		}
		media := body.Content["application/json"]
		if len(body.Content) != 1 || media.Schema == nil {
			return MCPOperationContract{}, xerror.Unexpected().Detailf("request requires a reviewed media mapping")
		}
		fields["body"], contract.BodyExample = media.Schema, media.Example
		contract.BodyExamples, err = doc.namedMCPExamples(media)
		if err != nil {
			return MCPOperationContract{}, err
		}
		if body.Required {
			required = append(required, "body")
		}
	}
	inputComponents, err := doc.mcpComponents(omissions, true)
	if err != nil {
		return MCPOperationContract{}, err
	}
	input, err := exportMCPSchema(inputComponents, mcpObject(fields, required), doc.internal, false)
	if err != nil {
		return MCPOperationContract{}, xerror.Wrapf("input schema: %w", err)
	}
	contract.InputSchema = input
	outputComponents, err := doc.mcpComponents(omissions, false)
	if err != nil {
		return MCPOperationContract{}, err
	}

	emptyResponse := false
	for _, status := range slices.Sorted(maps.Keys(operation.Responses)) {
		value := operation.Responses[status]
		response, err := resolveMCPRef(value, value.Ref, "responses", doc.Components.Responses)
		if err != nil {
			return MCPOperationContract{}, err
		}
		media := response.Content["application/json"]
		if status == successStatus && result.mediaType != "" {
			media = response.Content[result.mediaType]
		}
		examples, err := doc.namedMCPExamples(media)
		if err != nil {
			return MCPOperationContract{}, err
		}
		contract.Responses = append(contract.Responses, MCPResponseContract{
			Status: status, Description: response.Description, MediaTypes: slices.Sorted(maps.Keys(response.Content)), Example: media.Example,
			Examples: examples,
		})
		if !strings.HasPrefix(status, "2") {
			continue
		}
		if optionalResult && status == "204" && status != successStatus && len(response.Content) == 0 {
			emptyResponse = true
			continue
		}
		if status != successStatus {
			return MCPOperationContract{}, xerror.Unexpected().Detailf("unmapped success response %s", status)
		}
		schema := media.Schema
		switch {
		case status == "204" && len(response.Content) == 0:
			schema = mcpObject(map[string]any{}, nil)
		case len(response.Content) != 1 || schema == nil:
			return MCPOperationContract{}, xerror.Unexpected().Detailf("response %s requires a reviewed media mapping", status)
		}
		if ref, ok := schema["$ref"].(string); ok {
			if len(schema) != 1 {
				return MCPOperationContract{}, xerror.Unexpected().Detailf("response %s has a schema reference with siblings", status)
			}
			schema, err = resolveMCPRef(schema, ref, "schemas", outputComponents)
			if err != nil {
				return MCPOperationContract{}, err
			}
		}
		if schema["type"] == nil && mcpComposedObject(schema, outputComponents) {
			schema = maps.Clone(schema)
			schema["type"] = "object"
		}
		if result.field != "" {
			kind := "array"
			if result.mediaType != "" {
				kind = "string"
			}
			if schema["type"] != kind || schema["nullable"] == true {
				return MCPOperationContract{}, xerror.Unexpected().Detailf("response %s no longer matches the reviewed %s result", status, kind)
			}
			schema = mcpObject(map[string]any{result.field: schema}, []string{result.field})
			if media.Example != nil {
				contract.Responses[len(contract.Responses)-1].Example = map[string]any{result.field: media.Example}
			}
			if result.mediaType != "" {
				for i := range examples {
					examples[i].Value = map[string]any{result.field: examples[i].Value}
				}
			}
		}
		if schema["type"] != "object" || schema["nullable"] == true {
			return MCPOperationContract{}, xerror.Unexpected().Detailf("response %s requires a reviewed MCP result object", status)
		}
		if optionalResult {
			schema = map[string]any{"type": "object", "anyOf": []any{schema, mcpObject(map[string]any{}, nil)}}
		}
		contract.OutputSchema, err = exportMCPSchema(outputComponents, schema, doc.internal, true)
		if err != nil {
			return MCPOperationContract{}, xerror.Wrapf("output schema: %w", err)
		}
	}
	if optionalResult && !emptyResponse {
		return MCPOperationContract{}, xerror.Unexpected().Detail("MCP empty result requires a separate content-free 204 response")
	}
	if contract.OutputSchema == nil {
		return MCPOperationContract{}, xerror.Unexpected().Detailf("missing success response %s", successStatus)
	}
	return contract, nil
}

func (doc mcpDocument) namedMCPExamples(media mcpMedia) ([]MCPNamedExample, error) {
	var examples []MCPNamedExample
	for _, name := range slices.Sorted(maps.Keys(media.Examples)) {
		value := media.Examples[name]
		example, err := resolveMCPRef(value, value.Ref, "examples", doc.Components.Examples)
		if err != nil {
			return nil, err
		}
		if example.Ref != "" || example.ExternalURL != "" || example.Value.Kind == 0 {
			return nil, xerror.Unexpected().Detailf("MCP example %q requires an inline value", name)
		}
		var payload any
		if err := example.Value.Decode(&payload); err != nil {
			return nil, xerror.Wrapf("read MCP example %s: %w", name, err)
		}
		examples = append(examples, MCPNamedExample{Name: name, Summary: example.Summary, Value: payload})
	}
	return examples, nil
}

// MCP requires an explicit object root. The OpenAPI composition may already
// imply that type. Keep its original branch constraints in the projection.
func mcpComposedObject(schema map[string]any, components map[string]map[string]any) bool {
	object := func(raw any) bool {
		branch, _ := raw.(map[string]any)
		if ref, ok := branch["$ref"].(string); ok && len(branch) == 1 {
			branch, _ = resolveMCPRef(branch, ref, "schemas", components)
		}
		return branch["type"] == "object" && branch["nullable"] != true
	}
	if branches, ok := schema["allOf"].([]any); ok && slices.ContainsFunc(branches, object) {
		return true
	}
	for _, keyword := range []string{"oneOf", "anyOf"} {
		branches, _ := schema[keyword].([]any)
		if len(branches) > 0 && !slices.ContainsFunc(branches, func(raw any) bool { return !object(raw) }) {
			return true
		}
	}
	return false
}

func (doc mcpDocument) mcpComponents(omissions []MCPFieldOmission, fromInput bool) (map[string]map[string]any, error) {
	if len(omissions) == 0 {
		return doc.Components.Schemas, nil
	}
	components := maps.Clone(doc.Components.Schemas)
	for _, omission := range omissions {
		if omission.QueryParameter != "" {
			continue
		}
		if omission.FromInput != fromInput {
			continue
		}
		component := maps.Clone(components[omission.Component])
		properties, _ := component["properties"].(map[string]any)
		if properties[omission.Property] == nil {
			return nil, xerror.Unexpected().Detailf("unknown MCP field %s.%s", omission.Component, omission.Property)
		}
		required, _ := component["required"].([]any)
		if slices.Contains(required, any(omission.Property)) {
			return nil, xerror.Unexpected().Detailf("cannot omit required MCP field %s.%s", omission.Component, omission.Property)
		}
		properties = maps.Clone(properties)
		delete(properties, omission.Property)
		component["properties"] = properties
		component["additionalProperties"] = false
		components[omission.Component] = component
	}
	return components, nil
}

func mcpObject(properties map[string]any, required []string) map[string]any {
	schema := map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}

func resolveMCPRef[T any](value T, ref, section string, components map[string]T) (T, error) {
	if ref == "" {
		return value, nil
	}
	name, local := strings.CutPrefix(ref, "#/components/"+section+"/")
	target, found := components[name]
	if !local || !found || strings.ContainsAny(name, "/~") {
		return value, xerror.Unexpected().Detailf("unsupported OpenAPI reference %q", ref)
	}
	return target, nil
}
