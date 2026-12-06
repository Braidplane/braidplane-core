package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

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
