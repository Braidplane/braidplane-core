package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

// DelegatedProviderBinding resolves the exact principal and target for a provider
// request in its admission transaction. Workers recheck the binding separately.
func DelegatedProviderBinding(ctx context.Context, db postgres.DBTX, input Input) (mcpauth.QueuedAuthorization, error) {
	principal, matches := delegationMatchesInput(ctx, input)
	binding, ok := ctx.Value(delegatedCredentialKey{}).(mcpauth.QueuedAuthorization)
	if !matches || !ok || input.OrgSlug == nil || binding.GrantID <= 0 {
		return mcpauth.QueuedAuthorization{}, ErrQueuedDelegationDenied
	}
	facts, err := authstore.Resolve(ctx, db, *input.OrgSlug, input.UserSlug, input.APIKeySlug, input.Target)
	if err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	organizationTarget := input.Target == (model.AuthorizationTarget{}) && facts.OrganizationID != ""
	if !facts.Valid || facts.PrincipalID != principal.PrincipalID || (facts.TargetID == "" && !organizationTarget) || !permitsOperation(input, facts) {
		return mcpauth.QueuedAuthorization{}, ErrQueuedAuthorityLost
	}
	allowed, err := evaluateTenant(ctx, input, facts)
	if err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	if !allowed {
		return mcpauth.QueuedAuthorization{}, ErrQueuedAuthorityLost
	}
	binding.PrincipalID, binding.OrganizationID, binding.TargetID = facts.PrincipalID, facts.OrganizationID, facts.TargetID
	binding.OperationScopeKey = DelegationScopeKey(input.Source, input.Operation)
	if err := checkQueuedCredential(ctx, db, binding, input); err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	return binding, nil
}

// DelegatedGitLabProofWebhookBinding checks the existing source policy and separate live provider consent.
func DelegatedGitLabProofWebhookBinding(ctx context.Context, db postgres.DBTX, input Input) (mcpauth.QueuedAuthorization, error) {
	if input.Operation != OperationEnableDataSourceProof || input.Action != model.Update || input.Resource != model.ResourceDataSources ||
		!DelegatedOperationInScope(ctx, OperationSetupGitLabProofWebhook) {
		return mcpauth.QueuedAuthorization{}, ErrQueuedDelegationDenied
	}
	binding, err := DelegatedProviderBinding(ctx, db, input)
	if err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	input.Action = model.Read
	if _, err := DelegatedProviderBinding(ctx, db, input); err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	input.Operation = OperationSetupGitLabProofWebhook
	if err := checkQueuedCredential(ctx, db, binding, input); err != nil {
		return mcpauth.QueuedAuthorization{}, err
	}
	return binding, nil
}
