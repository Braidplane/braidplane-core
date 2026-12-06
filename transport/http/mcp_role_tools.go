package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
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

func (s *server) prepareMCPListRoles(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListRolesParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListRolesParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	invocation := MCPInvocation{
		Action: model.Read, Resource: model.ResourceRoles,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listRoles(ctx, org, params)
		},
	}
	if rolesIncludeDeleted(params) {
		invocation.AdditionalChecks = []MCPAdditionalCheck{{Action: model.Restore}}
	}
	return invocation, nil
}

func (s *server) prepareMCPListRoleGrants(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListRoleGrantsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListRoleGrantsParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	if params.Direction == nil {
		params.Direction = new(api.ListRoleGrantsParamsDirectionNext)
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceRoles,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listRoleGrants(ctx, org, params)
		},
	}, nil
}
