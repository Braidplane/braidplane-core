package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPRemoveMember(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			User api.UserSlugParam `json:"user_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	member, err := slug.New(args.Path.User)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceMembers,
		Target: model.AuthorizationTarget{Kind: "members", Slug: member},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.membersService.RemoveMember(ctx, org, member, reqctx.AuditActor(ctx))
		},
	}, nil
}
