package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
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
	var args struct {
		Path struct {
			Source string `json:"ds_slug"`
			Query  string `json:"query_slug"`
		} `json:"path"`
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
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceQueries,
		Target: queryAuthorizationTarget(source, query, ""),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getQuery(ctx, org, source, query)
		},
	}, nil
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
