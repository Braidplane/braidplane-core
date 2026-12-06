package http

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPGetRole(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Role string `json:"role_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	role, err := slug.New(args.Path.Role)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceRoles, Target: model.AuthorizationTarget{Kind: "roles", Slug: role},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getRole(ctx, org, role)
		},
	}, nil
}

func (s *server) prepareMCPListRolePermissionCatalog(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceRoles,
		Execute: func(context.Context, slug.Slug) (any, error) {
			return rolePermissionCatalog(), nil
		},
	}, nil
}
