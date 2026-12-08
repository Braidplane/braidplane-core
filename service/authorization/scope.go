package authorization

import (
	"context"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
)

// WithDecisionScope carries allowed object identities into subsequent database units of work.
func WithDecisionScope(ctx context.Context) context.Context {
	return postgres.WithTransactionChecks(ctx)
}

type delegatedAPIKeyRoleDecisionKey struct{}

// WithDelegatedAPIKeyRoleDecision retains the verified role for same-role reads and revocation.
func WithDelegatedAPIKeyRoleDecision(ctx context.Context, input Input) context.Context {
	if !input.needsDelegatedAPIKeyRole() {
		return ctx
	}
	return context.WithValue(ctx, delegatedAPIKeyRoleDecisionKey{}, new(slug.Slug))
}

func (input Input) needsDelegatedAPIKeyRole() bool {
	return input.Source == SourceDelegatedMachine && input.Resource == model.ResourceAPIKeys &&
		(input.Action == model.Read || input.Action == model.Delete)
}

func AuthorizedDelegatedAPIKeyRole(ctx context.Context) slug.Slug {
	role, _ := ctx.Value(delegatedAPIKeyRoleDecisionKey{}).(*slug.Slug)
	if role == nil {
		return ""
	}
	return *role
}

func bindDecision(ctx context.Context, input Input, original model.AuthorizationFacts) {
	captureOperationRead(ctx, input, original.TargetID)
	org := *input.OrgSlug
	var keyRole slug.Slug
	if input.needsDelegatedAPIKeyRole() {
		keyRole = original.APIKeyRoleSlug
		if captured, ok := ctx.Value(delegatedAPIKeyRoleDecisionKey{}).(*slug.Slug); ok {
			*captured = keyRole
		}
	}
	postgres.AddTransactionCheck(ctx, func(ctx context.Context, db postgres.DBTX) error {
		current, err := authstore.Resolve(ctx, db, org, input.UserSlug, input.APIKeySlug, input.Target)
		if err != nil {
			return err
		}
		if !current.Valid || current.OrganizationID != original.OrganizationID || current.TargetID != original.TargetID ||
			current.ProjectID != original.ProjectID || current.EnvironmentID != original.EnvironmentID ||
			current.PrincipalID != original.PrincipalID || !slices.Equal(current.AncestorIDs, original.AncestorIDs) {
			return xerror.New(xerror.KindForbidden, "AUTHORIZATION_TARGET_CHANGED", "The authorized principal or target changed")
		}
		if (keyRole == "" || current.APIKeyRoleSlug == keyRole) && permitsOperation(input, current) {
			allowed, err := evaluateTenant(ctx, input, current)
			if err != nil {
				return err
			}
			if allowed {
				return nil
			}
		}
		return xerror.New(xerror.KindForbidden, "AUTHORIZATION_REVOKED", "Permission was revoked before the operation")
	})
}
