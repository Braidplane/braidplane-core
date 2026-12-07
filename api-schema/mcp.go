package apischema

import (
	"encoding/json"
	"strings"
	"sync"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var mcpSource = sync.OnceValues(func() (*MCPProjector, error) {
	return newMCPProjector(Source(), false)
})

// MCPObjectSchema derives a standalone JSON Schema for a catalog-selected Core
// component. The catalog owns operation selection and sensitive-field mapping.
func MCPObjectSchema(name string) (json.RawMessage, error) {
	projector, err := mcpSource()
	if err != nil {
		return nil, err
	}
	return exportObject(projector.doc.Components.Schemas, name)
}

func exportObject(components map[string]map[string]any, name string) (json.RawMessage, error) {
	root := components[name]
	if root["type"] != "object" || root["nullable"] == true {
		return nil, xerror.Unexpected().Detailf("expected Core object component %q", name)
	}
	return exportMCPSchema(components, root, false, false)
}

func exportMCPSchema(components map[string]map[string]any, root map[string]any, internal, result bool) (json.RawMessage, error) {
	export := schemaExport{components: components, defs: map[string]any{}, internal: internal, result: result}
	object, err := export.convert(root)
	if err != nil {
		return nil, err
	}
	object["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	if len(export.defs) > 0 {
		object["$defs"] = export.defs
	}
	data, err := json.Marshal(object)
	if err != nil {
		return nil, xerror.Wrapf("encode MCP schema: %w", err)
	}
	return data, nil
}

type schemaExport struct {
	components map[string]map[string]any
	defs       map[string]any
	internal   bool
	result     bool
}

func (e schemaExport) convert(raw any) (map[string]any, error) {
	src, ok := raw.(map[string]any)
	if !ok {
		return nil, xerror.Unexpected().Detailf("expected schema object")
	}
	out := map[string]any{}
	for key, value := range src {
		switch key {
		case "x-go-type", "x-go-type-skip-optional-pointer": // Generator hints do not change the JSON contract.
		case "x-mcp-scalar":
			if value != true || src["type"] != nil || src["nullable"] == true ||
				src["allOf"] != nil || src["oneOf"] != nil || src["anyOf"] != nil {
				return nil, xerror.Unexpected().Detail("invalid MCP scalar schema")
			}
			out["type"] = []string{"string", "boolean", "number"}
		case "$ref":
			ref, _ := value.(string)
			name, local := strings.CutPrefix(ref, "#/components/schemas/")
			target := e.components[name]
			if !local || target == nil || len(src) != 1 || strings.ContainsAny(name, "/~") {
				return nil, xerror.Unexpected().Detailf("unsupported Core schema reference %q", ref)
			}
			out["$ref"] = "#/$defs/" + name
			if _, seen := e.defs[name]; !seen {
				e.defs[name] = nil // Reserve before descending into recursive types.
				var err error
				e.defs[name], err = e.convert(target)
				if err != nil {
					return nil, err
				}
			}
		case "properties":
			props, ok := value.(map[string]any)
			if !ok {
				return nil, xerror.Unexpected().Detailf("invalid properties")
			}
			fields := map[string]any{}
			for field, schema := range props {
				converted, err := e.convert(schema)
				if err != nil {
					return nil, xerror.Wrapf("property %s: %w", field, err)
				}
				fields[field] = converted
			}
			out[key] = fields
		case "additionalProperties", "items", "not":
			if _, ok := value.(bool); ok && key == "additionalProperties" {
				out[key] = value
				continue
			}
			child, err := e.convert(value)
			if err != nil {
				return nil, err
			}
			out[key] = child
		case "oneOf", "allOf", "anyOf":
			items, ok := value.([]any)
			if !ok {
				return nil, xerror.Unexpected().Detailf("invalid %s", key)
			}
			variants := make([]any, 0, len(items))
			for _, item := range items {
				child, err := e.convert(item)
				if err != nil {
					return nil, err
				}
				variants = append(variants, child)
			}
			out[key] = variants
		case "exclusiveMinimum", "exclusiveMaximum":
			// In 3.0 the boolean modifies a separate inclusive bound.
			if value == true {
				bound := strings.ToLower(strings.TrimPrefix(key, "exclusive"))
				if src[bound] == nil {
					return nil, xerror.Unexpected().Detailf("missing %s", bound)
				}
				out[key] = src[bound]
			}
		case "format":
			switch value {
			case "byte":
				out["contentEncoding"] = "base64"
			case "date-time", "email", "uuid", "uri", "int32", "int64", "float", "double":
				out[key] = value
			default:
				return nil, xerror.Unexpected().Detailf("unsupported schema format %v", value)
			}
		case "example":
			out["examples"] = []any{value}
		case "discriminator":
			if !mcpLocalDiscriminator(src, value) {
				return nil, xerror.Unexpected().Detailf("unsupported OpenAPI discriminator")
			}
		case "readOnly":
			if _, ok := value.(bool); !ok || !e.result {
				return nil, xerror.Unexpected().Detail(`unsupported Core schema keyword "readOnly"`)
			}
			out[key] = value
		case "type", "description", "title", "default", "enum", "required", "minimum", "maximum", "multipleOf", "minLength", "maxLength", "pattern", "minItems", "maxItems", "uniqueItems", "minProperties", "maxProperties":
			out[key] = value
		case "x-internal":
			if internal, valid := value.(bool); !valid || internal && !e.internal {
				return nil, xerror.Unexpected().Detail("internal MCP schema requires an explicit internal operation")
			}
		case "nullable", "x-enum-varnames", "x-omitempty":
		default:
			return nil, xerror.Unexpected().Detailf("unsupported Core schema keyword %q", key)
		}
	}
	if src["format"] == "byte" {
		const base64Pattern = "^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?$"
		branches, _ := out["allOf"].([]any)
		out["allOf"] = append(branches, map[string]any{"pattern": base64Pattern})
	}
	// Core rejects null for an untyped 3.0 schema unless a composition admits it.
	if out["type"] == nil && src["$ref"] == nil && src["allOf"] == nil && src["oneOf"] == nil && src["anyOf"] == nil {
		out["type"] = []string{"object", "array", "string", "number", "boolean"}
	}
	if src["nullable"] == true {
		return map[string]any{"anyOf": []any{out, map[string]any{"type": "null"}}}, nil
	}
	return out, nil
}

// An explicit local discriminator only hints which oneOf branch to evaluate.
// The branches themselves retain their constraints in the JSON Schema.
func mcpLocalDiscriminator(schema map[string]any, raw any) bool {
	discriminator, _ := raw.(map[string]any)
	property, _ := discriminator["propertyName"].(string)
	mapping, _ := discriminator["mapping"].(map[string]any)
	branches, _ := schema["oneOf"].([]any)
	if property == "" || len(branches) == 0 || len(mapping) < len(branches) {
		return false
	}
	mapped := make(map[string]bool, len(branches))
	for _, branch := range branches {
		object, _ := branch.(map[string]any)
		ref, _ := object["$ref"].(string)
		if _, exists := mapped[ref]; !strings.HasPrefix(ref, "#/components/schemas/") || exists {
			return false
		}
		mapped[ref] = false
	}
	for _, value := range mapping {
		ref, _ := value.(string)
		if _, exists := mapped[ref]; !exists {
			return false
		}
		mapped[ref] = true
	}
	for _, covered := range mapped {
		if !covered {
			return false
		}
	}
	return true
}
