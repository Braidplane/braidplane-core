package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type pipelineInputAuthorizationKey struct{}

type pipelineInputAuthorization struct {
	policy    Service
	operation string
}

// WithPipelineInputAuthorization carries the HTTP operation to the point where a saved input is resolved.
func WithPipelineInputAuthorization(ctx context.Context, policy Service, operation string) context.Context {
	return context.WithValue(ctx, pipelineInputAuthorizationKey{}, pipelineInputAuthorization{policy: policy, operation: operation})
}

// CheckPipelineInputRead verifies a delegated secondary read in the caller's database snapshot.
func CheckPipelineInputRead(ctx context.Context, org slug.Slug, input Input) error {
	identity, _ := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	principal := identity.principal
	source := principal.Source()
	if source == "" {
		return nil
	}
	access, _ := ctx.Value(pipelineInputAuthorizationKey{}).(pipelineInputAuthorization)
	denied := xerror.New(xerror.KindForbidden, "PIPELINE_INPUT_FORBIDDEN", "Permission to read a pipeline input is required")
	if access.policy == nil {
		return denied
	}
	input.Operation, input.Source, input.Action = access.operation, source, model.Read
	input.OrgSlug, input.UserSlug, input.APIKeySlug = &org, principal.User, principal.APIKey
	allowed, err := access.policy.Can(ctx, input)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if !allowed {
		return denied
	}
	return nil
}
