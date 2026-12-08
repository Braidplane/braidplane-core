package datasourcessvc

import (
	"context"
	"encoding/json"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

func savedGitHubCleanupRepository(saved []byte, binding model.GitProviderBinding) (gitconnector.ProviderConfig, int64, bool) {
	config, id, valid := savedGitHubFileRepository(saved)
	return config, id, valid && binding.Provider == model.DataSourceTypeGithub.String() &&
		binding.GitHubInstallationID > 0 && binding.GitHubAccountID > 0 && binding.GitLabAccountID == "" &&
		binding.ProviderRepositoryID == config.Repository.ID && binding.GitHubRepositoryName == config.Repository.FullName
}

// GitHubProjectCleanupConfig derives a runtime destination from the exact retained saved repository.
func GitHubProjectCleanupConfig(saved []byte, binding model.GitProviderBinding) ([]byte, error) {
	config, _, valid := savedGitHubCleanupRepository(saved, binding)
	if !valid {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	raw, err := json.Marshal(gitconnector.Config{RepoURL: config.Repository.WebURL + ".git", BasePath: config.BasePath})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return raw, nil
}

func (s *service) resolveGitHubProjectCleanupCredential(ctx context.Context, org slug.Slug, source *repods.DataSource, binding model.GitProviderBinding) (*GitExecutionAuth, error) {
	config, repositoryID, valid := savedGitHubCleanupRepository(source.Config, binding)
	if !valid || source.Type != model.DataSourceTypeGithub || source.ReadOnly || !providercall.HasCheck(ctx) ||
		binding.CredentialVersion == "" || gitHubFileReadCredentialVersion(source) != binding.CredentialVersion {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	manager, supported := s.githubApps.(interface {
		TokenForProjectCleanup(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error)
	})
	if !supported {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(source.Type, storedConnectorMethod(source.Type, source.Credential)); err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	token, err := manager.TokenForProjectCleanup(ctx, org, githubappsvc.ProposalTokenScope{
		InstallationID: binding.GitHubInstallationID, AccountID: binding.GitHubAccountID,
		RepositoryID: repositoryID, RepositoryName: config.Repository.FullName, Authorize: providercall.Check,
	})
	if xerror.Is(err, githubappsvc.ErrInvalidInstall) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, err
	}
	if token.InstallationID != binding.GitHubInstallationID || token.AccountID != binding.GitHubAccountID ||
		token.RepositoryID != repositoryID || token.RepositoryName != binding.GitHubRepositoryName ||
		token.Token == "" || token.ContentsPermission != "write" || token.PullRequestsPermission != "" ||
		token.ChecksPermission != "" || token.AppID <= 0 || !token.ExpiresAt.After(time.Now()) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	credentials, err := json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Username: "x-access-token", Token: token.Token})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return &GitExecutionAuth{
		GitConfigurationHash: binding.ConfigDigest, GitWritable: true, GitDataSourceSlug: source.Slug.String(),
		GitCredentialSlug: source.Credential.Slug.String(), GitCredentialRevision: source.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano),
		CredentialReference: binding.CredentialVersion, DataSourceType: source.Type, ConfigJSON: source.Config, CredentialsJSON: credentials,
		GitHubContentsPermission: gitHubContentsPermission(&token), GitHubCleanupExpiresAt: &token.ExpiresAt,
	}, nil
}
