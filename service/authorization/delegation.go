package authorization

import (
	"context"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
)

var ErrDelegatedAuthorizationChanged = xerror.New(xerror.KindForbidden, "MCP_DELEGATION_CHANGED", "Delegated authorization changed before the operation")

// DelegatedPrincipal identifies the account, membership, or key verified by the OAuth issuer.
type DelegatedPrincipal struct {
	Organization, User, APIKey slug.Slug
	PrincipalID                string
	InstanceInventory          bool
}

func (p DelegatedPrincipal) Source() Source {
	switch {
	case p.InstanceInventory:
		if p.Organization == "" && p.User != "" && p.APIKey == "" && strings.HasPrefix(p.PrincipalID, "user:") {
			return SourceDelegatedInstance
		}
		return ""
	case p.Organization == "" && p.User != "" && p.APIKey == "" && strings.HasPrefix(p.PrincipalID, "user:"):
		return SourceDelegatedAccount
	case p.User != "" && p.APIKey == "":
		return SourceDelegatedUser
	case p.User == "" && p.APIKey != "":
		return SourceDelegatedMachine
	default:
		return ""
	}
}

// EventActor attributes a delegated effect to the authenticated user or API key.
func (p DelegatedPrincipal) EventActor() model.EventActor {
	if p.User != "" {
		return model.UserEventActor(p.User)
	}
	if p.APIKey != "" {
		return model.APIKeyEventActor(p.APIKey)
	}
	return model.SystemEventActor()
}

type delegatedPrincipalKey struct{}

type delegatedIdentity struct {
	principal DelegatedPrincipal
	scopeKeys []string
}

// WithDelegatedPrincipal carries verified authentication and checks it again inside the protected database snapshot.
// Only the issuer's token verifier should bind a principal.
func WithDelegatedPrincipal(ctx context.Context, principal DelegatedPrincipal, scopeKeys []string, revalidate func(context.Context, postgres.DBTX) error) context.Context {
	if revalidate == nil {
		return ctx
	}
	ctx = WithDecisionScope(ctx)
	postgres.AddTransactionCheck(ctx, revalidate)
	return context.WithValue(ctx, delegatedPrincipalKey{}, delegatedIdentity{principal: principal, scopeKeys: slices.Clone(scopeKeys)})
}

func DelegatedSource(ctx context.Context) Source {
	identity, _ := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	return identity.principal.Source()
}

// DelegatedForOrganization reports whether the verified tenant principal belongs to the requested organization.
func DelegatedForOrganization(ctx context.Context, org slug.Slug) bool {
	identity, _ := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	return org != "" && identity.principal.Organization == org
}

// DelegatedOperationInScope checks the verified grant before dispatching to an operation.
// Callers still need Can for each action and target used by the operation.
func DelegatedOperationInScope(ctx context.Context, operation string) bool {
	identity, _ := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	return identity.permitsOperation(operation)
}

func (identity delegatedIdentity) permitsOperation(operation string) bool {
	return allowsDelegatedOperation(identity.principal.Source(), operation, identity.scopeKeys)
}

func allowsDelegatedOperation(source Source, operation string, scopeKeys []string) bool {
	key := DelegationScopeKey(source, operation)
	if key == "" || !slices.Contains(scopeKeys, key) {
		return false
	}
	return !slices.ContainsFunc(PipelineUpdateStageScopes(source, operation), func(stage string) bool {
		return stage == "" || !slices.Contains(scopeKeys, stage)
	})
}

// PipelineUpdateStageScopes returns the draft and publication consent revisions for a compound update.
func PipelineUpdateStageScopes(source Source, operation string) []string {
	if operation != OperationUpdatePipeline {
		return nil
	}
	return []string{DelegationScopeKey(source, "savePipelineDraft"), DelegationScopeKey(source, "publishPipelineDraft")}
}

func (source Source) delegated() bool {
	return source == SourceDelegatedUser || source == SourceDelegatedMachine || source == SourceDelegatedAccount || source == SourceDelegatedInstance
}

func delegationMatchesInput(ctx context.Context, input Input) (DelegatedPrincipal, bool) {
	identity, delegated := ctx.Value(delegatedPrincipalKey{}).(delegatedIdentity)
	principal := identity.principal
	if !delegated || !input.Source.delegated() {
		return principal, !delegated && !input.Source.delegated()
	}
	if !identity.permitsOperation(input.Operation) || principal.Source() != input.Source || principal.PrincipalID == "" ||
		principal.User != input.UserSlug || principal.APIKey != input.APIKeySlug {
		return principal, false
	}
	if input.Source == SourceDelegatedInstance {
		return principal, input.OrgSlug == nil && input.ResourceOwnerSlug == nil
	}
	if input.Source == SourceDelegatedAccount {
		return principal, input.OrgSlug == nil && input.ResourceOwnerSlug != nil && *input.ResourceOwnerSlug == principal.User
	}
	return principal, input.OrgSlug != nil && principal.Organization == *input.OrgSlug && principal.Organization != ""
}
