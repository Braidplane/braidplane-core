package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPGetMemberInvitation(raw json.RawMessage) (MCPInvocation, error) {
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
		Action: model.Read, Resource: model.ResourceMembers,
		Target: model.AuthorizationTarget{Kind: "member_invitations", Slug: invitation},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getMemberInvitation(ctx, org, invitation)
		},
	}, nil
}
