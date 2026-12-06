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
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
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
		Target: model.AuthorizationTarget{Kind: "queries", DataSourceSlug: source, Slug: query},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getQuery(ctx, org, source, query)
		},
	}, nil
}
