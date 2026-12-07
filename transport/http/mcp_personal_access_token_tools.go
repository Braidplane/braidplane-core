package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPListPersonalAccessTokens(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListPersonalAccessTokensParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListPersonalAccessTokensParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceProfile,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.listPersonalAccessTokens(ctx, user, params)
		},
	}, nil
}

func (s *server) prepareMCPGetPersonalAccessToken(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPPersonalAccessToken(raw, model.Read, s.getPersonalAccessToken)
}

func (s *server) prepareMCPRevokePersonalAccessToken(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPPersonalAccessToken(raw, model.Update, func(ctx context.Context, user, token slug.Slug) (struct{}, error) {
		return struct{}{}, s.patsService.RevokePersonalAccessToken(ctx, user, token)
	})
}

func prepareMCPPersonalAccessToken[Result any](raw json.RawMessage, action model.Action, run func(context.Context, slug.Slug, slug.Slug) (Result, error)) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Token api.PATSlugParam `json:"pat_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	token, err := slug.New(args.Path.Token)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: action, Resource: model.ResourceProfile,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return run(ctx, user, token)
		},
	}, nil
}
