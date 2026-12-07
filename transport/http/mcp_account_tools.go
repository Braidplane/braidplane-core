package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func mcpAccountOwner(ctx context.Context) (slug.Slug, error) {
	input, ok := ctx.Value(mcpPolicyInputKey{}).(authorization.Input)
	if !ok || input.Source != authorization.SourceDelegatedAccount || input.ResourceOwnerSlug == nil {
		return "", xerror.Unexpected().Detail("MCP adapter is missing its authorized account")
	}
	return *input.ResourceOwnerSlug, nil
}

func (s *server) prepareMCPGetUserProfile(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceProfile,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.getUserProfile(ctx, user)
		},
	}, nil
}

func (s *server) prepareMCPPatchUserProfile(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.UpdateUserProfile `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	if args.Body.MfaEmailEnabled != nil {
		return MCPInvocation{}, xerror.ValidationFailed().Detail("MFA requires a recent browser sign-in")
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceProfile,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.patchUserProfile(ctx, user, args.Body)
		},
	}, nil
}

func (s *server) prepareMCPListMyMemberInvitations(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListMyMemberInvitationsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListMyMemberInvitationsParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceProfile,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.listMyMemberInvitations(ctx, user, params)
		},
	}, nil
}

func (s *server) prepareMCPDeclineMyMemberInvitation(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Organization api.SlugParam           `json:"slug"`
			Invitation   api.InvitationSlugParam `json:"invitation_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	org, invitation, err := parseInvitationPath(args.Path.Organization, args.Path.Invitation)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceProfile,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.declineMyMemberInvitation(ctx, user, org, invitation, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPCreateOrganization(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.NewOrganization `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	input, err := newOrganizationFromRequest(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.createOrganization(ctx, user, reqctx.AuditActor(ctx), input)
		},
	}, nil
}

func (s *server) prepareMCPListMyOrganizations(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListOrganizationsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListOrganizationsParams
	params.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.listOrganizations(ctx, user, params)
		},
	}, nil
}
