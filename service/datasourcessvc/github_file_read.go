package datasourcessvc

import (
	"context"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

var githubFileRepositoryName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9_.-]+$`)

func savedGitHubFileRepository(raw []byte) (gitconnector.ProviderConfig, int64, bool) {
	var config gitconnector.ProviderConfig
	if err := json.Unmarshal(raw, &config); err != nil {
		return gitconnector.ProviderConfig{}, 0, false
	}
	repo := config.Repository
	id, err := strconv.ParseInt(repo.ID, 10, 64)
	_, name, _ := strings.Cut(repo.FullName, "/")
	valid := err == nil && id > 0 && strconv.FormatInt(id, 10) == repo.ID &&
		githubFileRepositoryName.MatchString(repo.FullName) && name != "." && name != ".." &&
		name == repo.Name && repo.WebURL == "https://github.com/"+repo.FullName
	return config, id, valid
}

// SupportsManagedGitHubFileRead reports whether the saved configuration identifies a managed repository.
func SupportsManagedGitHubFileRead(configJSON []byte) bool {
	_, _, ok := savedGitHubFileRepository(configJSON)
	return ok
}

func gitHubFileReadCredentialVersion(ds *repods.DataSource) string {
	return gitHubFileReadVersion(ds, false)
}

func gitHubFileReadVersion(ds *repods.DataSource, allowInactive bool) string {
	credential := ds.Credential
	if (!ds.IsActive && !allowInactive) || credential == nil || credential.Slug == "" ||
		credential.Kind != credentialssvc.CredentialKindStaticSecret.String() ||
		credential.Status != credentialssvc.CredentialStatusActive.String() || credential.RevokedAt != nil ||
		!SupportsManagedGitHubFileRead(ds.Config) {
		return ""
	}
	return credentialssvc.RuntimeCredentialVersion(credential.Slug, credential.UpdatedAt)
}

func (s *service) gitHubFileReadBinding(ctx context.Context, org slug.Slug, configJSON []byte) (model.GitHubFileReadBinding, error) {
	config, repositoryID, ok := savedGitHubFileRepository(configJSON)
	if !ok || s.githubApps == nil {
		return model.GitHubFileReadBinding{}, authorization.ErrQueuedAuthorityLost
	}
	connection, err := s.githubApps.Get(ctx, org)
	if err != nil {
		return model.GitHubFileReadBinding{}, err
	}
	if connection == nil || connection.InstallationID <= 0 || connection.AccountID <= 0 || connection.DeletedAt != nil || connection.SuspendedAt != nil {
		return model.GitHubFileReadBinding{}, authorization.ErrQueuedAuthorityLost
	}
	for _, repo := range connection.Repositories {
		if repo.ID == repositoryID && repo.FullName == config.Repository.FullName {
			return model.GitHubFileReadBinding{InstallationID: connection.InstallationID, AccountID: connection.AccountID}, nil
		}
	}
	return model.GitHubFileReadBinding{}, authorization.ErrQueuedAuthorityLost
}

// GitHubFileReadToken identifies the issued token's expiry and the repository branch it reported.
type GitHubFileReadToken struct {
	DefaultBranch string    `json:"default_branch,omitempty"`
	ExpiresAt     time.Time `json:"expires_at"`
}

// GitHubFileReadAccess carries the binding and non-secret token metadata across the executor boundary.
type GitHubFileReadAccess struct {
	Binding model.GitHubFileReadBinding `json:"binding"`
	Token   GitHubFileReadToken         `json:"token"`
}

type gitHubFileReadScopeKey struct{}

type gitHubFileReadScope struct {
	configDigest  string
	version       string
	verify        func(context.Context) error
	allowInactive bool
}

// WithGitHubFileRead pins the saved source and keeps checking the selected App installation after token mint.
func WithGitHubFileRead(ctx context.Context, config []byte, version string, authorize func(context.Context) error) context.Context {
	return withGitHubFileRead(ctx, config, version, authorize, false)
}

func withGitHubFileRead(ctx context.Context, config []byte, version string, authorize func(context.Context) error, allowInactive bool) context.Context {
	scope := &gitHubFileReadScope{configDigest: model.GitConfigurationHash(config), version: version, allowInactive: allowInactive}
	ctx = context.WithValue(ctx, gitHubFileReadScopeKey{}, scope)
	return providercall.WithCheck(ctx, func(ctx context.Context) error {
		if authorize == nil {
			return authorization.ErrQueuedAuthorityLost
		}
		if err := authorize(ctx); err != nil {
			return err
		}
		if scope.verify != nil {
			return scope.verify(ctx)
		}
		return nil
	})
}

func (s *service) resolveScopedGitHubFileRead(ctx context.Context, org slug.Slug, ds *repods.DataSource, scope *gitHubFileReadScope) (*GitExecutionAuth, error) {
	if ds.Type != model.DataSourceTypeGithub || gitHubFileReadVersion(ds, scope.allowInactive) != scope.version ||
		model.GitConfigurationHash(ds.Config) != scope.configDigest || scope.version == "" || scope.verify != nil {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(ds.Type, storedConnectorMethod(ds.Type, ds.Credential)); err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	binding, err := s.gitHubFileReadBinding(ctx, org, ds.Config)
	if err != nil {
		return nil, err
	}
	var expires time.Time
	scope.verify = func(ctx context.Context) error {
		if !expires.IsZero() && !expires.After(time.Now()) {
			return authorization.ErrQueuedAuthorityLost
		}
		current, err := s.gitHubFileReadBinding(ctx, org, ds.Config)
		if err != nil {
			return err
		}
		if current != binding {
			return authorization.ErrQueuedAuthorityLost
		}
		return nil
	}
	credentials, token, err := s.resolveGitHubFileRead(ctx, org, ds.Config, binding)
	if err != nil {
		return nil, err
	}
	expires = token.ExpiresAt
	return &GitExecutionAuth{
		DataSourceType: ds.Type, GitConfigurationHash: scope.configDigest, CredentialReference: scope.version,
		CredentialsJSON: credentials, GitHubFileRead: &GitHubFileReadAccess{Binding: binding, Token: *token},
	}, nil
}

func (s *service) resolveGitHubFileRead(ctx context.Context, org slug.Slug, configJSON []byte, binding model.GitHubFileReadBinding) ([]byte, *GitHubFileReadToken, error) {
	config, repositoryID, ok := savedGitHubFileRepository(configJSON)
	manager, supported := s.githubApps.(interface {
		TokenForRepositoryRead(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error)
	})
	if !ok || !supported || !providercall.HasCheck(ctx) {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, nil, err
	}
	token, err := manager.TokenForRepositoryRead(ctx, org, githubappsvc.ProposalTokenScope{
		InstallationID: binding.InstallationID, AccountID: binding.AccountID, RepositoryID: repositoryID,
		RepositoryName: config.Repository.FullName, Authorize: providercall.Check,
	})
	if xerror.Is(err, githubappsvc.ErrInvalidInstall) {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, nil, err
	}
	if token.InstallationID != binding.InstallationID || token.AccountID != binding.AccountID ||
		token.RepositoryID != repositoryID || token.RepositoryName != config.Repository.FullName ||
		token.Token == "" || token.ContentsPermission != "read" || !token.ExpiresAt.After(time.Now()) {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, nil, err
	}
	credentials, err := json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Username: "x-access-token", Token: token.Token})
	if err != nil {
		return nil, nil, xerror.Unexpected().With(err)
	}
	return credentials, &GitHubFileReadToken{ExpiresAt: token.ExpiresAt, DefaultBranch: token.RepositoryDefaultBranch}, nil
}

// GitHubFileReadConfig derives a runtime destination from the exact saved GitHub repository.
func GitHubFileReadConfig(saved []byte, token *GitHubFileReadToken) ([]byte, error) {
	config, _, ok := savedGitHubFileRepository(saved)
	if !ok || token == nil || !token.ExpiresAt.After(time.Now()) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	branch := strings.TrimSpace(config.Repository.DefaultBranch)
	if branch == "" {
		branch = strings.TrimSpace(token.DefaultBranch)
	}
	raw, err := json.Marshal(gitconnector.Config{RepoURL: config.Repository.WebURL + ".git", DefaultBranch: branch, BasePath: config.BasePath})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return raw, nil
}
