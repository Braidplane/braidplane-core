package datasourcessvc

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func (s *service) resolveGitLabProposalAuth(ctx context.Context, org slug.Slug, ds *repods.DataSource, guard *gitBranchProposalCredential) (*GitExecutionAuth, error) {
	authority := guard.authority
	managed, ok := managedProviderGitConfig(ds)
	if !ok || !gitLabProposalSourceMatches(ds, authority, guard.version) || managed.Repository.ID != authority.ProviderRepositoryID ||
		repostore.NormalizeRemoteURL(managed.Repository.WebURL) != authority.GitRepository {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	apiBaseURL, err := managedGitLabAPIBaseURL(managed.Repository)
	if err != nil || !strings.EqualFold(apiBaseURL.Host, authority.ProviderHost) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(ds.Type, storedConnectorMethod(ds.Type, ds.Credential)); err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	ctx = gitlaboauth.WithExpectedBaseURL(ctx, strings.TrimSuffix(apiBaseURL.String(), "/api/v4"))
	payload, version, err := s.resolveVersionedCredentialPayload(postgres.WithoutTransaction(ctx), org, ds, guard.version)
	if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) || xerror.Is(err, credentialssvc.ErrCredentialNotFound) || xerror.Is(err, gitlaboauth.ErrDestinationChanged) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, err
	}
	// Copy only the credential that passed the post-renewal and destination checks into the executor envelope.
	defer clear(payload)
	credentialSlug, revision, valid := strings.Cut(version, "/")
	if !valid || credentialSlug != authority.GitCredentialSlug || revision == "" {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	current, err := postgres.InRead(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, db postgres.DBTX) (*repods.DataSource, error) {
		return s.repo.FindBySlug(ctx, db, org, ds.Slug)
	})
	if err != nil {
		return nil, err
	}
	if !gitLabProposalSourceMatches(current, authority, version) || current.Credential.AccessTokenExpiresAt == nil || !current.Credential.AccessTokenExpiresAt.After(time.Now()) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := guard.check(postgres.WithoutTransaction(ctx), version); err != nil {
		return nil, err
	}
	guard.version, guard.expires = version, *current.Credential.AccessTokenExpiresAt
	var credentials gitconnector.Credentials
	if err := json.Unmarshal(payload, &credentials); err != nil || credentials.AuthType != gitconnector.AuthTypeHTTPS || strings.TrimSpace(credentials.Token) == "" {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	repo, apiBase, err := s.resolveManagedGitLabDestination(ctx, managed.Repository, credentials.Token)
	if xerror.Is(err, gitlaboauth.ErrDestinationChanged) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, err
	}
	if repo.CloneURL != managed.Repository.WebURL+".git" {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	return &GitExecutionAuth{
		GitConfigurationHash: authority.GitConfigurationHash, GitWritable: true, GitDataSourceSlug: authority.GitDataSourceSlug,
		GitCredentialSlug: credentialSlug, GitCredentialRevision: revision, CredentialReference: version,
		DataSourceType: ds.Type, ConfigJSON: ds.Config, CredentialsJSON: slices.Clone(payload),
		ProviderAPI: &GitProviderAPIAccess{RepositoryPath: repo.ID, APIBaseURL: apiBase, OAuth: true, ExpiresAt: guard.expires},
	}, nil
}

func gitLabProposalSourceMatches(ds *repods.DataSource, authority model.PipelineProposalAuthorityPayload, version string) bool {
	if ds == nil || ds.Type != model.DataSourceTypeGitlab || !ds.OrganizationGitLabConnection || !ds.IsActive || ds.ReadOnly ||
		ds.Slug.String() != authority.GitDataSourceSlug || model.GitConfigurationHash(ds.Config) != authority.GitConfigurationHash ||
		authority.PublicationMode != model.PipelineProposalModeOrganizationService || authority.ExecutingPrincipalID != authority.ProviderAccountID {
		return false
	}
	cred := ds.Credential
	return cred != nil && cred.Slug.String() == authority.GitCredentialSlug && cred.Kind == credentialssvc.CredentialKindOAuth2Grant.String() &&
		cred.Status == "active" && cred.RevokedAt == nil && cred.Provider == "gitlab" && cred.Account.ID != "" && cred.Account.ID == authority.ProviderAccountID &&
		slices.Contains(cred.Scopes, "api") && slices.Contains(cred.Scopes, "write_repository") &&
		credentialssvc.RuntimeCredentialVersion(cred.Slug, cred.UpdatedAt) == version
}

// PrepareGitLabProposalExecutionAuth derives Git transport settings from the exact saved provider configuration.
func PrepareGitLabProposalExecutionAuth(ctx context.Context, request GitExecutionAuth, authority model.PipelineProposalAuthorityPayload) (*GitDataSourceAuth, error) {
	access := request.ProviderAPI
	if authority.AuthoritySource != model.PipelineProposalAuthoritySourceGitLabOAuth || authority.PublicationMode != model.PipelineProposalModeOrganizationService ||
		!providercall.HasCheck(ctx) || request.DataSourceType != model.DataSourceTypeGitlab || !request.GitWritable ||
		request.GitDataSourceSlug != authority.GitDataSourceSlug || request.GitCredentialSlug != authority.GitCredentialSlug ||
		request.GitCredentialRevision == "" || request.CredentialReference != request.GitCredentialSlug+"/"+request.GitCredentialRevision ||
		request.GitConfigurationHash != authority.GitConfigurationHash || model.GitConfigurationHash(request.ConfigJSON) != authority.GitConfigurationHash ||
		access == nil || !access.OAuth || !access.ExpiresAt.After(time.Now()) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	var saved gitconnector.ProviderConfig
	if err := json.Unmarshal(request.ConfigJSON, &saved); err != nil {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	apiBaseURL, err := managedGitLabAPIBaseURL(saved.Repository)
	if err != nil || !strings.EqualFold(apiBaseURL.Host, authority.ProviderHost) || apiBaseURL.String() != access.APIBaseURL || saved.Repository.ID == "" ||
		saved.Repository.ID != authority.ProviderRepositoryID || access.RepositoryPath != saved.Repository.ID ||
		repostore.NormalizeRemoteURL(saved.Repository.WebURL) != authority.GitRepository {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	var credential gitconnector.Credentials
	if err := json.Unmarshal(request.CredentialsJSON, &credential); err != nil || credential.AuthType != gitconnector.AuthTypeHTTPS || strings.TrimSpace(credential.Token) == "" {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	request.ConfigJSON, err = json.Marshal(gitconnector.Config{
		RepoURL: saved.Repository.WebURL + ".git", DefaultBranch: saved.Repository.DefaultBranch, BasePath: saved.BasePath,
	})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return PrepareGitExecutionAuth(ctx, request)
}
