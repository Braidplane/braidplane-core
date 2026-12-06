package http

import (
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
	return model.AuthorizationTarget{Kind: "queries", DataSourceSlug: source, Slug: query}, nil
}
