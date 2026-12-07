package http

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPListQueries(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Source string `json:"ds_slug"`
		} `json:"path"`
		Query struct {
			api.ListQueriesParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	source, err := slug.New(args.Path.Source)
	if err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListQueriesParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	invocation := MCPInvocation{
		Action: model.Read, Resource: model.ResourceQueries,
		Target: queryAuthorizationTarget(source, "", ""),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listQueries(ctx, org, source, params)
		},
	}
	if ptr.Value(params.IncludeDeleted) {
		invocation.AdditionalChecks = []MCPAdditionalCheck{{Action: model.Restore, Target: invocation.Target}}
	}
	return invocation, nil
}

func (s *server) prepareMCPGetQuery(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpQueryTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceQueries, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getQuery(ctx, org, target.DataSourceSlug, target.Slug)
		},
	}, nil
}

func (s *server) prepareMCPExecuteQuery(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpQueryTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var args struct {
		Body api.ExecuteQueryRequest `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Execute, Resource: model.ResourceQueries, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "query.execute"); err != nil {
				return nil, err
			}
			return s.executeSavedQuery(ctx, org, target.DataSourceSlug, target.Slug, reqctx.AuditActor(ctx), args.Body.Parameters)
		},
	}, nil
}

func (s *server) prepareMCPArchiveQuery(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPQueryLifecycle(raw, model.Delete, s.queriesService.Delete)
}

func (s *server) prepareMCPRestoreQuery(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPQueryLifecycle(raw, model.Restore, s.queriesService.Restore)
}

func (s *server) prepareMCPPurgeQuery(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPQueryLifecycle(raw, model.Purge, s.queriesService.Purge)
}

func prepareMCPQueryLifecycle(raw json.RawMessage, action model.Action, change func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor) error) (MCPInvocation, error) {
	target, err := mcpQueryTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: action, Resource: model.ResourceQueries, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, change(ctx, org, target.DataSourceSlug, target.Slug, reqctx.AuditActor(ctx))
		},
	}, nil
}

func mcpQueryTarget(raw json.RawMessage) (model.AuthorizationTarget, error) {
	var args struct {
		Path struct {
			Source string `json:"ds_slug"`
			Query  string `json:"query_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return model.AuthorizationTarget{}, err
	}
	source, err := slug.New(args.Path.Source)
	if err != nil {
		return model.AuthorizationTarget{}, err
	}
	query, err := slug.New(args.Path.Query)
	if err != nil {
		return model.AuthorizationTarget{}, err
	}
	return queryAuthorizationTarget(source, query, ""), nil
}

type mcpQueryWriteReceipt struct {
	DataSourceSlug api.Slug `json:"data_source_slug"`
	Slug           api.Slug `json:"slug"`
}

func (s *server) prepareMCPCreateQuery(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Source string `json:"ds_slug"`
		} `json:"path"`
		Body json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	source, err := slug.New(args.Path.Source)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body api.NewQuery
	if err := json.Unmarshal(args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceQueries,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			saved, err := s.createQueryDefinition(ctx, org, source, reqctx.AuditActor(ctx), body, args.Body)
			return mcpQueryWriteReceipt{DataSourceSlug: saved.DataSourceSlug, Slug: saved.Slug}, err
		},
	}, nil
}

func (s *server) prepareMCPUpdateQuery(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Source string `json:"ds_slug"`
			Query  string `json:"query_slug"`
		} `json:"path"`
		Body json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	source, err := slug.New(args.Path.Source)
	if err != nil {
		return MCPInvocation{}, err
	}
	query, err := slug.New(args.Path.Query)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body api.UpdateQuery
	if err := json.Unmarshal(args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceQueries,
		Target: queryAuthorizationTarget(source, query, ""),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			saved, err := s.updateQueryDefinition(ctx, org, source, query, reqctx.AuditActor(ctx), body, args.Body)
			return mcpQueryWriteReceipt{DataSourceSlug: saved.DataSourceSlug, Slug: saved.Slug}, err
		},
	}, nil
}

// normalizeMCPIntegers adapts schema-declared integers for Go's typed decoders while preserving freeform JSON numbers.
func normalizeMCPIntegers(schema *jsonschema.Schema, value any, preserveDraftLiterals bool) (any, error) {
	if schema == nil {
		return value, nil
	}
	// Pipeline contract bounds and enum values retain their original JSON number
	// tokens. Their integer schema branch is not a Go integer field.
	if preserveDraftLiterals && (strings.HasSuffix(schema.Location, "#/$defs/PipelineSchemaContractValidationBound") ||
		strings.HasSuffix(schema.Location, "#/$defs/PipelineSchemaContractValidationLiteral")) {
		return value, nil
	}
	var err error
	if schema.Ref != nil {
		value, err = normalizeMCPIntegers(schema.Ref, value, preserveDraftLiterals)
		if err != nil {
			return nil, err
		}
	}
	for _, branch := range schema.AllOf {
		value, err = normalizeMCPIntegers(branch, value, preserveDraftLiterals)
		if err != nil {
			return nil, err
		}
	}
	// Use a single matching branch so an untyped alternative cannot change the representation of a number.
	for _, alternatives := range [][]*jsonschema.Schema{schema.OneOf, schema.AnyOf} {
		var selected *jsonschema.Schema
		for _, branch := range alternatives {
			if branch.Validate(value) == nil {
				if selected != nil {
					selected = nil
					break
				}
				selected = branch
			}
		}
		if selected != nil {
			value, err = normalizeMCPIntegers(selected, value, preserveDraftLiterals)
			if err != nil {
				return nil, err
			}
		}
	}
	switch input := value.(type) {
	case json.Number:
		if schema.Types != nil {
			types := schema.Types.ToStrings()
			if slices.Contains(types, "integer") && !slices.Contains(types, "number") {
				var integer mcpInteger
				if err := integer.UnmarshalJSON([]byte(input)); err != nil {
					return nil, err
				}
				return int64(integer), nil
			}
		}
	case map[string]any:
		for name, child := range input {
			property := schema.Properties[name]
			if property == nil {
				property, _ = schema.AdditionalProperties.(*jsonschema.Schema)
			}
			input[name], err = normalizeMCPIntegers(property, child, preserveDraftLiterals)
			if err != nil {
				return nil, err
			}
		}
	case []any:
		for i, child := range input {
			input[i], err = normalizeMCPIntegers(schema.Items2020, child, preserveDraftLiterals)
			if err != nil {
				return nil, err
			}
		}
	}
	return value, nil
}

type mcpQueryExecutionPath struct {
	Source    string `json:"ds_slug"`
	Query     string `json:"query_slug"`
	Execution string `json:"execution_slug"`
}

func (p mcpQueryExecutionPath) querySlugs() (slug.Slug, slug.Slug, error) {
	source, err := slug.New(p.Source)
	if err != nil {
		return "", "", err
	}
	query, err := slug.New(p.Query)
	return source, query, err
}

func (s *server) prepareMCPListQueryExecutions(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpQueryExecutionPath `json:"path"`
		Query struct {
			api.ListQueryExecutionsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	source, query, err := args.Path.querySlugs()
	if err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListQueryExecutionsParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceQueries, Target: queryAuthorizationTarget(source, query, ""),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listQueryExecutions(ctx, org, source, query, params)
		},
	}, nil
}

func (s *server) prepareMCPGetQueryExecution(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpQueryExecutionPath `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	source, query, err := args.Path.querySlugs()
	if err != nil {
		return MCPInvocation{}, err
	}
	execution, err := slug.New(args.Path.Execution)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceQueries, Target: queryAuthorizationTarget(source, query, execution),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getQueryExecution(ctx, org, source, query, execution)
		},
	}, nil
}

func (s *server) prepareMCPQueryExecutionSummary(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceQueries,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getQueryExecutionSummary(ctx, org)
		},
	}, nil
}
