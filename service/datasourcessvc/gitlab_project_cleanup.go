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
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func savedGitLabCleanupRepository(raw []byte, binding model.GitProviderBinding) (gitconnector.ProviderConfig, string, bool) {
	config, instance, valid := managedGitLabFileRepository(raw)
	return config, instance, valid && binding.Provider == model.DataSourceTypeGitlab.String() &&
		binding.ProviderRepositoryID == config.Repository.ID && positiveGitLabID(binding.GitLabAccountID) &&
		binding.GitHubInstallationID == 0 && binding.GitHubAccountID == 0 && binding.GitHubRepositoryName == ""
}

// GitLabProjectCleanupConfig derives a runtime destination from the exact retained GitLab repository.
func GitLabProjectCleanupConfig(raw []byte, binding model.GitProviderBinding) ([]byte, string, error) {
	saved, instance, valid := savedGitLabCleanupRepository(raw, binding)
	if !valid {
		return nil, "", authorization.ErrQueuedAuthorityLost
	}
	config, err := json.Marshal(gitconnector.Config{
		RepoURL: saved.Repository.WebURL + ".git", DefaultBranch: saved.Repository.DefaultBranch, BasePath: saved.BasePath,
	})
	return config, instance + "/api/v4", err
}

func (s *service) resolveGitLabProjectCleanupCredential(ctx context.Context, org slug.Slug, source *repods.DataSource, binding model.GitProviderBinding) (*GitExecutionAuth, error) {
	saved, instance, valid := savedGitLabCleanupRepository(source.Config, binding)
	guard, guarded := ctx.Value(gitExecutionCredentialKey{}).(gitExecutionCredentialCheck)
	if !valid || !guarded || guard.accept == nil || guard.version != binding.CredentialVersion ||
		!gitLabCleanupCredentialMatches(source, binding, guard.version) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(source.Type, storedConnectorMethod(source.Type, source.Credential)); err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	ctx = gitlaboauth.WithExpectedBaseURL(ctx, instance)
	ctx = gitlaboauth.WithExpectedAccountID(ctx, binding.GitLabAccountID)
	ctx = gitlaboauth.WithExpectedRefreshAccount(ctx, binding.GitLabAccountID)
	ctx = gitlaboauth.WithVerifiedRefresh(ctx)
	runtime, err := s.credentials.ResolveRuntimeCredential(postgres.WithoutTransaction(ctx), credentialssvc.ResolveRuntimeCredentialParams{
		Owner: dataSourceCredentialOwner(org, source.Slug), ExpectedVersion: guard.version, ExpectedGitLabInstance: instance,
	})
	if err != nil {
		return nil, gitLabFileReadError(err)
	}
	defer clear(runtime.PlaintextJSON)
	var token struct {
		AccessToken string   `json:"access_token"`
		Scopes      []string `json:"granted_scopes"`
	}
	if runtime.Kind != credentialssvc.CredentialKindOAuth2Grant || json.Unmarshal(runtime.PlaintextJSON, &token) != nil ||
		strings.TrimSpace(token.AccessToken) == "" || !slices.Contains(token.Scopes, "api") || !slices.Contains(token.Scopes, "write_repository") {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	credentialSlug, revision, valid := strings.Cut(runtime.Version, "/")
	if !valid || credentialSlug != source.Credential.Slug.String() || revision == "" {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	current, err := postgres.InRead(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, db postgres.DBTX) (*repods.DataSource, error) {
		return s.repo.FindBySlug(ctx, db, org, source.Slug)
	})
	if err != nil {
		return nil, err
	}
	if !gitLabCleanupCredentialMatches(current, binding, runtime.Version) || current.Credential.Slug != source.Credential.Slug ||
		!current.Credential.AccessTokenExpiresAt.After(time.Now()) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := guard.accept(ctx, runtime.Version); err != nil {
		return nil, err
	}
	repository, apiBase, err := s.resolveManagedGitLabDestination(ctx, saved.Repository, token.AccessToken)
	if err != nil {
		return nil, gitLabFileReadError(err)
	}
	if repository.CloneURL != saved.Repository.WebURL+".git" {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	credentials, err := json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Username: "oauth2", Token: token.AccessToken})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return &GitExecutionAuth{
		DataSourceType: source.Type, GitConfigurationHash: binding.ConfigDigest, GitWritable: true, GitDataSourceSlug: source.Slug.String(),
		GitCredentialSlug: credentialSlug, GitCredentialRevision: revision, CredentialReference: runtime.Version,
		ConfigJSON: source.Config, CredentialsJSON: credentials,
		ProviderAPI: &GitProviderAPIAccess{
			RepositoryPath: repository.ID, APIBaseURL: apiBase, OAuth: true, ExpiresAt: *current.Credential.AccessTokenExpiresAt,
		},
	}, nil
}

func gitLabCleanupCredentialMatches(ds *repods.DataSource, binding model.GitProviderBinding, version string) bool {
	if ds == nil || ds.Type != model.DataSourceTypeGitlab || !ds.OrganizationGitLabConnection ||
		ds.ReadOnly || model.GitConfigurationHash(ds.Config) != binding.ConfigDigest ||
		version == "" || gitLabFileReadCredentialVersion(ds) != version {
		return false
	}
	return ds.Credential.Account.ID == binding.GitLabAccountID &&
		slices.Contains(ds.Credential.Scopes, "api") && slices.Contains(ds.Credential.Scopes, "write_repository")
}
