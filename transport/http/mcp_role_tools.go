package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPGetRole(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRole(raw, model.Read, func(ctx context.Context, org, role slug.Slug) (any, error) {
		return s.getRole(ctx, org, role)
	})
}

func (s *server) prepareMCPArchiveRole(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRole(raw, model.Delete, func(ctx context.Context, org, role slug.Slug) (any, error) {
		return struct{}{}, s.rolesService.DeleteRole(ctx, org, role, reqctx.AuditActor(ctx))
	})
}

func prepareMCPRole(raw json.RawMessage, action model.Action, run func(context.Context, slug.Slug, slug.Slug) (any, error)) (MCPInvocation, error) {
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
		Action: action, Resource: model.ResourceRoles, Target: model.AuthorizationTarget{Kind: "roles", Slug: role},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return run(ctx, org, role)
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

func (s *server) prepareMCPRevokeRoleGrant(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Grant string `json:"grant_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	grant, err := slug.New(args.Path.Grant)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceRoles,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.rolesService.RevokeRoleGrant(ctx, org, grant, reqctx.AuditActor(ctx))
		},
	}, nil
}
