package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func prepareMCPEventRead[Query, Result any](raw json.RawMessage, read func(context.Context, slug.Slug, Query) (Result, error)) (MCPInvocation, error) {
	var args struct {
		Query Query `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEvents,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return read(ctx, org, args.Query)
		},
	}, nil
}

func (s *server) prepareMCPListEvents(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListEventsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPEventRead(raw, func(ctx context.Context, org slug.Slug, args query) (api.EventListResponse, error) {
		args.ListEventsParams.Limit = (*api.LimitParam)(args.Limit)
		return s.listEvents(ctx, org, args.ListEventsParams)
	})
}

func (s *server) prepareMCPListSecurityAuditEvents(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListSecurityAuditEventsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPEventRead(raw, func(ctx context.Context, org slug.Slug, args query) (api.EventListResponse, error) {
		args.ListSecurityAuditEventsParams.Limit = (*api.LimitParam)(args.Limit)
		return s.listSecurityAuditEvents(ctx, org, args.ListSecurityAuditEventsParams)
	})
}
