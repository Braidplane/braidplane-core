package http

import (
	"context"
	"encoding/json"
	"strconv"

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
		Target: model.AuthorizationTarget{Kind: "queries", DataSourceSlug: source, Slug: query},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			saved, err := s.updateQueryDefinition(ctx, org, source, query, reqctx.AuditActor(ctx), body, args.Body)
			return mcpQueryWriteReceipt{DataSourceSlug: saved.DataSourceSlug, Slug: saved.Slug}, err
		},
	}, nil
}

func decodeMCPQueryWriteBody(raw json.RawMessage, target any) error {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return err
	}
	// JSON Schema treats integral decimals and exponents as integers.
	for _, field := range []string{"row_limit", "timeout_seconds"} {
		if raw, found := object[field]; found {
			var value mcpInteger
			if err := value.UnmarshalJSON(raw); err != nil {
				return err
			}
			object[field] = strconv.AppendInt(nil, int64(value), 10)
		}
	}
	encoded, err := json.Marshal(object)
	if err != nil {
		return err
	}
	return json.Unmarshal(encoded, target)
}
