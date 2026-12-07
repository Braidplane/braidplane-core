package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPListAPIKeys(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListAPIKeysParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListAPIKeysParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceAPIKeys,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listAPIKeyMetadata(ctx, org, nil, params)
		},
	}, nil
}

func (s *server) prepareMCPGetAPIKey(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpAPIKeyTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceAPIKeys, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getAPIKeyMetadata(ctx, org, target.Slug, nil)
		},
	}, nil
}

func (s *server) prepareMCPRevokeAPIKey(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpAPIKeyTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceAPIKeys, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.revokeAPIKey(ctx, org, target.Slug, nil)
		},
	}, nil
}

func mcpAPIKeyTarget(raw json.RawMessage) (model.AuthorizationTarget, error) {
	var args struct {
		Path struct {
			APIKey string `json:"api_key_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return model.AuthorizationTarget{}, err
	}
	key, err := slug.New(args.Path.APIKey)
	if err != nil {
		return model.AuthorizationTarget{}, err
	}
	return model.AuthorizationTarget{Kind: "api_keys", Slug: key}, nil
}
