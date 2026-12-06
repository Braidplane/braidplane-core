package http

import (
	"bytes"
	"context"
	"encoding/json"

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

func (s *server) prepareMCPArchiveQuery(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPQueryLifecycle(raw, model.Delete, s.queriesService.Delete)
}

func (s *server) prepareMCPRestoreQuery(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPQueryLifecycle(raw, model.Restore, s.queriesService.Restore)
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
	if err := decodeMCPQueryWriteBody(args.Body, &body); err != nil {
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
	if err := decodeMCPQueryWriteBody(args.Body, &body); err != nil {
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

func decodeMCPQueryWriteBody(raw json.RawMessage, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		return err
	}
	// JSON Schema treats integral decimals and exponents as integers. Other numbers retain their original JSON representation.
	if err := normalizeMCPQueryIntegers(object, "row_limit", "timeout_seconds"); err != nil {
		return err
	}
	for _, name := range []string{"expected_input_contract", "output_contract"} {
		contract, _ := object[name].(map[string]any)
		fields, _ := contract["fields"].([]any)
		for _, rawField := range fields {
			field, _ := rawField.(map[string]any)
			if err := normalizeMCPQueryIntegers(field, "precision", "scale"); err != nil {
				return err
			}
			validations, _ := field["validations"].(map[string]any)
			if err := normalizeMCPQueryIntegers(validations, "min_length", "max_length"); err != nil {
				return err
			}
		}
	}
	encoded, err := json.Marshal(object)
	if err != nil {
		return err
	}
	return json.Unmarshal(encoded, target)
}

func normalizeMCPQueryIntegers(object map[string]any, fields ...string) error {
	for _, field := range fields {
		raw, ok := object[field].(json.Number)
		if !ok {
			continue
		}
		var value mcpInteger
		if err := value.UnmarshalJSON([]byte(raw)); err != nil {
			return err
		}
		object[field] = int64(value)
	}
	return nil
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
