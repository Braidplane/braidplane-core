package credentialssvc

import (
	"context"
	"slices"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// GitLabRepositoryDiscoveryAvailable reports whether the installation has a GitLab repository provider.
func (s *service) GitLabRepositoryDiscoveryAvailable() bool {
	_, available := s.providers["gitlab"].(RepositoryProvider)
	return available
}

func (s *service) ListOrganizationGitLabRepositories(ctx context.Context, org slug.Slug) ([]ProviderRepository, error) {
	return s.listGitLabRepositories(ctx, CredentialOwner{Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: org})
}

func (s *service) listGitLabRepositories(ctx context.Context, owner CredentialOwner) ([]ProviderRepository, error) {
	guarded, provider, access, err := s.gitLabRepositoryAccess(ctx, owner, "", nil)
	if err != nil {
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

func (s *service) resolveDelegatedGitLabRepository(ctx context.Context, params ResolveProviderRepositoryParams) (ProviderRepository, error) {
	owner := params.Owner
	if params.Provider != "gitlab" || params.ExpectedVersion == "" {
		return ProviderRepository{}, authorization.ErrQueuedDelegationDenied
	}
	var operation string
	var source slug.Slug
	switch {
	case owner.Kind == CredentialOwnerKindDataSource && owner.DataSourceSlug != "" && params.AttachSource == "":
		operation, source = "selectDataSourceProviderRepository", owner.DataSourceSlug
	case owner.Kind == CredentialOwnerKindOrganizationGitLab && params.AttachSource != "":
		operation, source = "attachDataSourceOrganizationGitLabConnection", params.AttachSource
	default:
		return ProviderRepository{}, authorization.ErrQueuedDelegationDenied
	}
	id, err := strconv.ParseInt(params.RepositoryID, 10, 64)
	if err != nil || id < 1 || strconv.FormatInt(id, 10) != params.RepositoryID {
		return ProviderRepository{}, ErrInvalidInput.Detail("GitLab repository ID must be a positive integer")
	}
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: operation,
		Action:    model.Update, Resource: model.ResourceDataSources, OrgSlug: &owner.OrgSlug,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
	}, authorization.DelegatedActor(ctx))
	guarded, provider, access, err := s.gitLabRepositoryAccess(ctx, owner, params.ExpectedVersion, &input)
	if err != nil {
		return ProviderRepository{}, err
	}
	repository, err := provider.ResolveRepository(guarded, access, params.RepositoryID)
	if err != nil {
		return ProviderRepository{}, err
	}
	if repository.ID != params.RepositoryID {
		return ProviderRepository{}, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(guarded); err != nil {
		return ProviderRepository{}, err
	}
	return repository, nil
}

func (s *service) gitLabRepositoryAccess(ctx context.Context, owner CredentialOwner, expectedVersion string, input *authorization.Input) (context.Context, RepositoryProvider, string, error) {
	provider, available := s.providers["gitlab"].(RepositoryProvider)
	if !available {
		return ctx, nil, "", ErrProviderNotConfigured
	}
	if err := validateOAuthOwner(owner); err != nil {
		return ctx, nil, "", err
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
		return ctx, nil, "", err
	}
	if grant.Status == CredentialStatusRevoked {
		return ctx, nil, "", ErrProviderGrantRevoked
	}
	if grant.Status != CredentialStatusActive || grant.Provider != "gitlab" {
		return ctx, nil, "", ErrCredentialNotFound
	}
	tokens, err := s.decryptTokenSet(grant)
	if err != nil {
		return ctx, nil, "", err
	}
	delegated := authorization.DelegatedSource(ctx) != ""
	if tokens.GitLabBaseURL == "" || grant.Account.ID == "" || tokens.Account.ID != grant.Account.ID || !gitLabRepositoryReadScopes(grant.Scopes) {
		return ctx, nil, "", ErrGitLabRepositoryGrantUnverified
	}
	ctx = gitlaboauth.WithExpectedBaseURL(ctx, tokens.GitLabBaseURL)
	// The fresh read also replays the requesting grant and the HTTP authorization decision.
	version := RuntimeCredentialVersion(grant.Slug, grant.UpdatedAt)
	if expectedVersion != "" && expectedVersion != version {
		return ctx, nil, "", ErrRuntimeCredentialChanged
	}
	var binding mcpauth.QueuedAuthorization
	callerCtx := ctx
	guarded := providercall.WithCheck(callerCtx, func(ctx context.Context) error {
		if err := providercall.Check(callerCtx); err != nil {
			return err
		}
		if input != nil {
			current, err := postgres.InRead(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, db postgres.DBTX) (mcpauth.QueuedAuthorization, error) {
				if input.Operation == "selectDataSourceProviderRepository" {
					read := *input
					read.Action = model.Read
					if _, err := authorization.DelegatedProviderBinding(ctx, db, read); err != nil {
						return mcpauth.QueuedAuthorization{}, err
					}
				}
				return authorization.DelegatedProviderBinding(ctx, db, *input)
			})
			if err != nil {
				return err
			}
			if binding.GrantID != 0 && current != binding {
				return authorization.ErrQueuedAuthorityLost
			}
			binding = current
		}
		current, err := load(ctx)
		if err != nil {
			return err
		}
		if current.Status != CredentialStatusActive || current.Provider != grant.Provider ||
			RuntimeCredentialVersion(current.Slug, current.UpdatedAt) != version ||
			current.Account.ID != grant.Account.ID || !gitLabRepositoryReadScopes(current.Scopes) {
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
		return ctx, nil, "", err
	}
	access, err := repositoryAccessToken(runtime)
	if err != nil {
		return ctx, nil, "", err
	}
	version = runtime.Version
	guarded = gitlaboauth.WithExpectedAccountID(guarded, grant.Account.ID)
	if err := providercall.Check(guarded); err != nil {
		return ctx, nil, "", err
	}
	return guarded, provider, access, nil
}

func gitLabRepositoryReadScopes(scopes []string) bool {
	return slices.Contains(scopes, "api") || slices.Contains(scopes, "read_api") && slices.Contains(scopes, "read_user")
}
