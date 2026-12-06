package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func prepareMCPMemberList[Query, Result any](raw json.RawMessage, list func(context.Context, slug.Slug, Query) (Result, error)) (MCPInvocation, error) {
	var args struct {
		Query Query `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceMembers,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return list(ctx, org, args.Query)
		},
	}, nil
}

func (s *server) prepareMCPListMembers(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListMembersParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPMemberList(raw, func(ctx context.Context, org slug.Slug, args query) (api.MemberListResponse, error) {
		args.ListMembersParams.Limit = (*api.LimitParam)(args.Limit)
		return s.listMembers(ctx, org, args.ListMembersParams)
	})
}

func (s *server) prepareMCPListMemberInvitations(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListMemberInvitationsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPMemberList(raw, func(ctx context.Context, org slug.Slug, args query) (api.MemberInvitationListResponse, error) {
		args.ListMemberInvitationsParams.Limit = (*api.LimitParam)(args.Limit)
		return s.listMemberInvitations(ctx, org, args.ListMemberInvitationsParams)
	})
}

func (s *server) prepareMCPGetMemberInvitation(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPMemberInvitation(raw, model.Read, s.getMemberInvitation)
}

func (s *server) prepareMCPRevokeMemberInvitation(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPMemberInvitation(raw, model.Delete, func(ctx context.Context, org, invitation slug.Slug) (api.MemberInvitation, error) {
		return s.revokeMemberInvitation(ctx, org, invitation, reqctx.AuditActor(ctx))
	})
}

func prepareMCPMemberInvitation(raw json.RawMessage, action model.Action, run func(context.Context, slug.Slug, slug.Slug) (api.MemberInvitation, error)) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Invitation api.InvitationSlugParam `json:"invitation_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	invitation, err := slug.New(args.Path.Invitation)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: action, Resource: model.ResourceMembers,
		Target: model.AuthorizationTarget{Kind: "member_invitations", Slug: invitation},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return run(ctx, org, invitation)
		},
	}, nil
}
