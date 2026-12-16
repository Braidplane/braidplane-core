package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// CheckWorkflowPermission only narrows authority already granted by HTTP or
// standing trigger admission. Delegated credentials still require their own
// claim and provider checks. Never infer a user from an organization slug.
func CheckWorkflowPermission(ctx context.Context, db postgres.DBTX, org slug.Slug, actor model.EventActor, action model.Action, resource model.Resource, target model.AuthorizationTarget) error {
	if actor.Slug == nil || *actor.Slug == "" || org == "" {
		return ErrQueuedAuthorityLost
	}
	var user, key slug.Slug
	switch actor.Type {
	case model.EventActorTypeUser:
		user = *actor.Slug
	case model.EventActorTypeAPIKey:
		key = *actor.Slug
	case model.EventActorTypeUnknown, model.EventActorTypeExternal, model.EventActorTypeSystem:
		return ErrQueuedAuthorityLost
	}
	facts, err := authstore.Resolve(ctx, db, org, user, key, target)
	if err != nil {
		return xerror.Wrapf("resolve current workflow permission: %w", err)
	}
	allowed, err := evaluateTenant(ctx, Input{OrgSlug: &org, UserSlug: user, APIKeySlug: key, Action: action, Resource: resource, Target: target}, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrQueuedAuthorityLost
	}
	return nil
}
