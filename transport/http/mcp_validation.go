package http

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const maxMCPFieldPath = 96

// Validator messages and instance keys can contain private arguments. Only
// report declared properties, array offsets and constraints from the schema.
func mcpArgumentDetail(schema *jsonschema.Schema, operation string, value any, err error) string {
	var root *jsonschema.ValidationError
	if !xerror.As(err, &root) {
		return ""
	}
	const maxIssues = 4
	var issues []string
	add := func(path, reason string) {
		if path == "" {
			path = "arguments"
		}
		if len(issues) < maxIssues && len(path) <= maxMCPFieldPath && len(reason) <= 80 {
			issues = append(issues, path+" "+reason)
		}
	}
	// PipelineSpec permits extra keys. Explain known wrappers only on a
	// failed comparison, without closing the schema or echoing arbitrary keys.
	if operation == "comparePipelineDeployment" {
		args, _ := value.(map[string]any)
		body, _ := args["body"].(map[string]any)
		_, metadata := body["metadata"]
		_, steps := body["steps"]
		for _, wrapper := range []string{"spec", "candidate_spec"} {
			if _, found := body[wrapper]; found && (!metadata || !steps) {
				add("body."+wrapper, "is unexpected. Put metadata and steps directly under body")
			}
		}
	}
	remaining := 64
	var visit func(*jsonschema.ValidationError)
	visit = func(e *jsonschema.ValidationError) {
		remaining--
		switch e.ErrorKind.(type) {
		case *kind.Schema, *kind.Reference, *kind.AllOf:
			for _, cause := range e.Causes {
				if remaining <= 0 || len(issues) >= maxIssues {
					break
				}
				visit(cause)
			}
			return
		}
		path, ok := mcpSchemaPath(schema, e.InstanceLocation)
		if !ok {
			return
		}
		switch k := e.ErrorKind.(type) {
		case *kind.Required:
			for _, key := range k.Missing[:min(len(k.Missing), maxIssues)] {
				add(strings.TrimPrefix(path+"."+key, "."), "is required")
			}
		case *kind.AdditionalProperties:
			add(path, "contains an unknown field")
		case *kind.Type:
			add(path, "must be of type "+strings.Join(k.Want, " or "))
		case *kind.Minimum:
			add(path, "must be at least "+k.Want.RatString())
		case *kind.Maximum:
			add(path, "must be at most "+k.Want.RatString())
		case *kind.ExclusiveMinimum:
			add(path, "must be greater than "+k.Want.RatString())
		case *kind.ExclusiveMaximum:
			add(path, "must be less than "+k.Want.RatString())
		case *kind.MinItems:
			add(path, fmt.Sprintf("must have at least %d item(s)", k.Want))
		case *kind.MaxItems:
			add(path, fmt.Sprintf("allows at most %d items", k.Want))
		case *kind.MinLength:
			add(path, fmt.Sprintf("must have at least %d character(s)", k.Want))
		case *kind.MaxLength:
			add(path, fmt.Sprintf("allows at most %d characters", k.Want))
		default:
			add(path, "does not match the expected schema")
		}
	}
	visit(root)
	slices.Sort(issues)
	return strings.Join(slices.Compact(issues), ". ")
}

func mcpSchemaPath(schema *jsonschema.Schema, location []string) (string, bool) {
	var path string
	for _, part := range location {
		for depth := 0; depth < 8 && (schema.Ref != nil || len(schema.AllOf) == 1); depth++ {
			if schema.Ref != nil {
				schema = schema.Ref
			} else {
				schema = schema.AllOf[0]
			}
		}
		if child := schema.Properties[part]; child != nil {
			path = strings.TrimPrefix(path+"."+part, ".")
			schema = child
		} else if schema.Items2020 != nil {
			index, err := strconv.ParseUint(part, 10, 32)
			if err != nil {
				return "", false
			}
			path += fmt.Sprintf("[%d]", index)
			schema = schema.Items2020
		} else {
			return "", false
		}
		if len(path) > maxMCPFieldPath {
			return "", false
		}
	}
	return path, true
}
