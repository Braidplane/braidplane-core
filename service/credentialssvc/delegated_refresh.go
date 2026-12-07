package credentialssvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func (s *service) refreshDelegatedGitLabGrant(ctx context.Context, grant CredentialGrant, actor model.EventActor) (CredentialMetadata, error) {
	if grant.Owner.Kind != CredentialOwnerKindDataSource || grant.Provider != model.DataSourceTypeGitlab.String() {
		return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
	}
	if grant.Status == CredentialStatusRevoked {
		return CredentialMetadata{}, ErrProviderGrantRevoked
	}
	if grant.Status != CredentialStatusActive {
		return CredentialMetadata{}, ErrCredentialNotFound
	}
	tokens, err := s.decryptTokenSet(grant)
	if err != nil {
		return CredentialMetadata{}, err
	}
	if tokens.GitLabBaseURL == "" || grant.Account.ID == "" || tokens.Account.ID != grant.Account.ID {
		return CredentialMetadata{}, ErrInvalidInput.WithPublicDetail("Reconnect this data source in Core to confirm the GitLab instance and account.")
	}
	ctx = gitlaboauth.WithExpectedBaseURL(ctx, tokens.GitLabBaseURL)
	ctx = gitlaboauth.WithExpectedRefreshAccount(ctx, grant.Account.ID)

	owner := grant.Owner
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: "refreshDataSourceProviderGrant", Action: model.Update, Resource: model.ResourceDataSources,
		OrgSlug: &owner.OrgSlug, Target: model.AuthorizationTarget{Kind: "datasources", Slug: owner.DataSourceSlug},
	}, authorization.DelegatedActor(ctx))
	var admitted mcpauth.QueuedAuthorization
	expected := grant
	check := func(ctx context.Context) error {
		return s.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, db postgres.DBTX) error {
			binding, err := authorization.DelegatedProviderBinding(ctx, db, input)
			if err != nil {
				return err
			}
			record, err := s.repo.FindOAuthGrant(ctx, db, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: owner}))
			if err != nil {
				return err
			}
			current := fromRepoCredentialGrant(record)
			if current.Owner != owner || current.Provider != expected.Provider || current.Status != CredentialStatusActive ||
				current.RevokedAt != nil || current.Slug != expected.Slug || !current.CreatedAt.Equal(expected.CreatedAt) ||
				!current.UpdatedAt.Equal(expected.UpdatedAt) || !current.GrantUpdatedAt.Equal(expected.GrantUpdatedAt) ||
				current.Account != expected.Account || (admitted.TargetID != "" && binding != admitted) {
				return authorization.ErrQueuedAuthorityLost
			}
			admitted = binding
			return nil
		})
	}
	ctx = providercall.WithCheck(postgres.WithoutTransaction(ctx), check)
	if err := check(ctx); err != nil {
		return CredentialMetadata{}, err
	}
	refreshed, err := s.refreshGrant(ctx, grant, s.now(), actor)
	if err != nil {
		return CredentialMetadata{}, err
	}
	expected = refreshed
	if err := check(ctx); err != nil {
		return CredentialMetadata{}, err
	}
	return metadataFromGrant(refreshed), nil
}
