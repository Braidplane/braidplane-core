package credentialssvc

import (
	"context"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// GitLabRepositoryDiscoveryAvailable reports whether the installation has a GitLab repository provider.
func (s *service) GitLabRepositoryDiscoveryAvailable() bool {
	_, available := s.providers["gitlab"].(RepositoryProvider)
	return available
}

func (s *service) ListOrganizationGitLabRepositories(ctx context.Context, org slug.Slug) ([]ProviderRepository, error) {
	owner := CredentialOwner{Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
	provider, available := s.providers["gitlab"].(RepositoryProvider)
	if !available {
		return nil, ErrProviderNotConfigured
	}
	if err := validateOAuthOwner(owner); err != nil {
		return nil, err
	}
	resolve := ResolveRuntimeCredentialParams{Owner: owner}
	load := func(ctx context.Context) (CredentialGrant, error) {
		return postgres.InRead(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, db postgres.DBTX) (CredentialGrant, error) {
			current, err := s.repo.FindOAuthGrant(ctx, db, toRepoResolveParams(resolve))
			if err != nil {
				return CredentialGrant{}, err
			}
			return fromRepoCredentialGrant(current), nil
		})
	}
	grant, err := load(ctx)
	if err != nil {
		return nil, err
	}
	if grant.Status == CredentialStatusRevoked {
		return nil, ErrProviderGrantRevoked
	}
	if grant.Status != CredentialStatusActive || grant.Provider != "gitlab" {
		return nil, ErrCredentialNotFound
	}
	tokens, err := s.decryptTokenSet(grant)
	if err != nil {
		return nil, err
	}
	delegated := authorization.DelegatedSource(ctx) != ""
	bound := tokens.GitLabBaseURL != ""
	if (delegated && !bound) || (bound && (grant.Account.ID == "" || tokens.Account.ID != grant.Account.ID || !gitLabRepositoryReadScopes(grant.Scopes))) {
		return nil, ErrGitLabRepositoryGrantUnverified
	}
	if bound {
		ctx = gitlaboauth.WithExpectedBaseURL(ctx, tokens.GitLabBaseURL)
		ctx = gitlaboauth.WithExpectedRefreshAccount(ctx, grant.Account.ID)
	}
	// The fresh read also replays the requesting grant and the HTTP authorization decision.
	version := RuntimeCredentialVersion(grant.Slug, grant.UpdatedAt)
	guarded := providercall.WithCheck(ctx, func(ctx context.Context) error {
		current, err := load(ctx)
		if err != nil {
			return err
		}
		if current.Status != CredentialStatusActive || current.Provider != grant.Provider ||
			RuntimeCredentialVersion(current.Slug, current.UpdatedAt) != version ||
			bound && (current.Account.ID != grant.Account.ID || !gitLabRepositoryReadScopes(current.Scopes)) {
			return ErrRuntimeCredentialChanged
		}
		if delegated && !current.AccessTokenExpires.IsZero() && !current.AccessTokenExpires.After(s.now()) {
			return ErrGitLabRepositoryGrantExpired
		}
		return nil
	})
	if delegated {
		ctx = guarded
	}
	runtime, err := s.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: owner, ExpectedVersion: version, RequireUnexpired: delegated})
	if err != nil {
		return nil, err
	}
	access, err := repositoryAccessToken(runtime)
	if err != nil {
		return nil, err
	}
	version = runtime.Version
	if bound {
		guarded = gitlaboauth.WithExpectedAccountID(guarded, grant.Account.ID)
	}
	if err := providercall.Check(guarded); err != nil {
		return nil, err
	}
	repositories, err := provider.ListRepositories(guarded, access)
	if err != nil {
		return nil, err
	}
	if err := providercall.Check(guarded); err != nil {
		return nil, err
	}
	return repositories, nil
}

func gitLabRepositoryReadScopes(scopes []string) bool {
	return slices.Contains(scopes, "api") || slices.Contains(scopes, "read_api") && slices.Contains(scopes, "read_user")
}
