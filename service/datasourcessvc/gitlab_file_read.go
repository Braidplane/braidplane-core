package datasourcessvc

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"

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

func managedGitLabFileRepository(raw []byte) (gitconnector.ProviderConfig, string, bool) {
	var config gitconnector.ProviderConfig
	if err := json.Unmarshal(raw, &config); err != nil {
		return gitconnector.ProviderConfig{}, "", false
	}
	repo := config.Repository
	if !positiveGitLabID(repo.ID) || !strings.Contains(repo.FullName, "/") {
		return gitconnector.ProviderConfig{}, "", false
	}
	for _, part := range strings.Split(repo.FullName, "/") {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "\\?#%") {
			return gitconnector.ProviderConfig{}, "", false
		}
	}
	remote, err := url.Parse(repo.WebURL)
	if err != nil || remote.RawPath != "" || remote.Path == "" || strings.ContainsAny(remote.Path, "\\?#%") {
		return gitconnector.ProviderConfig{}, "", false
	}
	for _, part := range strings.Split(strings.TrimPrefix(remote.Path, "/"), "/") {
		if part == "" || part == "." || part == ".." {
			return gitconnector.ProviderConfig{}, "", false
		}
	}
	apiBase, err := managedGitLabAPIBaseURL(repo)
	if err != nil {
		return gitconnector.ProviderConfig{}, "", false
	}
	return config, strings.TrimSuffix(apiBase.String(), "/api/v4"), true
}

func positiveGitLabID(value string) bool {
	id, err := strconv.ParseInt(value, 10, 64)
	return err == nil && id > 0 && strconv.FormatInt(id, 10) == value
}

// SupportsManagedGitLabFileRead checks the saved project and OAuth grant's read capabilities.
func SupportsManagedGitLabFileRead(config []byte, credential *credentialssvc.CredentialMetadata) bool {
	if credential == nil || credential.Slug == "" || credential.Kind != credentialssvc.CredentialKindOAuth2Grant ||
		credential.Status != credentialssvc.CredentialStatusActive || credential.OAuth.Provider != "gitlab" ||
		credential.OAuth.RevokedAt != nil || !positiveGitLabID(credential.OAuth.Account.ID) ||
		credential.OAuth.AccessTokenExpiresAt.IsZero() || !hasGitLabFileReadScopes(credential.OAuth.Scopes) {
		return false
	}
	_, _, valid := managedGitLabFileRepository(config)
	return valid
}

func hasGitLabFileReadScopes(scopes []string) bool {
	return (slices.Contains(scopes, "read_api") || slices.Contains(scopes, "api")) &&
		(slices.Contains(scopes, "read_repository") || slices.Contains(scopes, "write_repository"))
}

func gitLabFileReadCredentialVersion(ds *repods.DataSource) string {
	return gitLabFileReadVersion(ds, false)
}

func gitLabFileReadVersion(ds *repods.DataSource, allowInactive bool) string {
	cred := ds.Credential
	if (!ds.IsActive && !allowInactive) || cred == nil || cred.Slug == "" ||
		cred.Kind != credentialssvc.CredentialKindOAuth2Grant.String() || cred.Provider != "gitlab" ||
		cred.Status != credentialssvc.CredentialStatusActive.String() || cred.RevokedAt != nil ||
		!positiveGitLabID(cred.Account.ID) || cred.AccessTokenExpiresAt == nil ||
		!hasGitLabFileReadScopes(cred.Scopes) {
		return ""
	}
	if _, _, valid := managedGitLabFileRepository(ds.Config); !valid {
		return ""
	}
	return credentialssvc.RuntimeCredentialVersion(cred.Slug, cred.UpdatedAt)
}

// GitLabFileRead carries the verified account and default branch to the executor.
type GitLabFileRead struct {
	AccountID     string `json:"account_id"`
	DefaultBranch string `json:"default_branch,omitempty"`
}

type gitLabFileReadScopeKey struct{}

type gitLabFileReadScope struct {
	configDigest  string
	version       string
	account       string
	accept        func(context.Context, string) error
	allowInactive bool
}

// WithGitLabFileRead pins the saved source and binds an authorized credential renewal to it.
func WithGitLabFileRead(ctx context.Context, config []byte, version, account string, accept func(context.Context, string) error) context.Context {
	return withGitLabFileRead(ctx, config, version, account, accept, false)
}

func withGitLabFileRead(ctx context.Context, config []byte, version, account string, accept func(context.Context, string) error, allowInactive bool) context.Context {
	return context.WithValue(ctx, gitLabFileReadScopeKey{}, gitLabFileReadScope{
		configDigest: model.GitConfigurationHash(config), version: version, account: account, accept: accept, allowInactive: allowInactive,
	})
}

func (s *service) resolveScopedGitLabFileRead(ctx context.Context, org slug.Slug, ds *repods.DataSource, scope gitLabFileReadScope) (*GitExecutionAuth, error) {
	if ds.Type != model.DataSourceTypeGitlab || scope.accept == nil || model.GitConfigurationHash(ds.Config) != scope.configDigest {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(ds.Type, storedConnectorMethod(ds.Type, ds.Credential)); err != nil {
		return nil, err
	}
	var acceptedVersion string
	credentials, access, err := s.resolveGitLabFileRead(ctx, org, ds, scope.version, scope.account, scope.allowInactive, func(ctx context.Context, renewed string) error {
		acceptedVersion = renewed
		return scope.accept(ctx, renewed)
	})
	if err != nil {
		return nil, err
	}
	return &GitExecutionAuth{
		DataSourceType: ds.Type, GitConfigurationHash: scope.configDigest, CredentialReference: acceptedVersion,
		CredentialsJSON: credentials, GitLabFileRead: access,
	}, nil
}

func (s *service) resolveGitLabFileRead(ctx context.Context, org slug.Slug, ds *repods.DataSource, version, account string, allowInactive bool, accept func(context.Context, string) error) ([]byte, *GitLabFileRead, error) {
	saved, instance, valid := managedGitLabFileRepository(ds.Config)
	if ds.Type != model.DataSourceTypeGitlab || !valid || account == "" || !providercall.HasCheck(ctx) ||
		gitLabFileReadVersion(ds, allowInactive) != version || version == "" || ds.Credential.Account.ID != account {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	ctx = gitlaboauth.WithExpectedBaseURL(ctx, instance)
	ctx = gitlaboauth.WithExpectedAccountID(ctx, account)
	payload, renewed, err := s.resolveVersionedCredentialPayload(postgres.WithoutTransaction(ctx), org, ds, version)
	if err != nil {
		return nil, nil, gitLabFileReadError(err)
	}
	defer func() {
		if err != nil {
			clear(payload)
		}
	}()
	slug, _, _ := strings.Cut(renewed, "/")
	if slug != ds.Credential.Slug.String() {
		err = authorization.ErrQueuedAuthorityLost
		return nil, nil, err
	}
	if err = accept(ctx, renewed); err != nil {
		return nil, nil, err
	}
	var credentials gitconnector.Credentials
	if decodeErr := json.Unmarshal(payload, &credentials); decodeErr != nil || credentials.AuthType != gitconnector.AuthTypeHTTPS ||
		credentials.Username != "oauth2" || strings.TrimSpace(credentials.Token) == "" {
		err = authorization.ErrQueuedAuthorityLost
		return nil, nil, err
	}
	repository, _, err := s.resolveManagedGitLabDestination(ctx, saved.Repository, credentials.Token)
	if err != nil {
		return nil, nil, gitLabFileReadError(err)
	}
	if repository.CloneURL != saved.Repository.WebURL+".git" {
		err = authorization.ErrQueuedAuthorityLost
		return nil, nil, err
	}
	if err = providercall.Check(ctx); err != nil {
		return nil, nil, err
	}
	return payload, &GitLabFileRead{AccountID: account, DefaultBranch: repository.DefaultBranch}, nil
}

func gitLabFileReadError(err error) error {
	var denied providercall.DispatchDeniedError
	if xerror.As(err, &denied) {
		err = denied.Unwrap()
	}
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) || xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) ||
		xerror.Is(err, credentialssvc.ErrCredentialNotFound) ||
		xerror.Is(err, credentialssvc.ErrProviderGrantRevoked) || xerror.Is(err, gitlaboauth.ErrDestinationChanged) ||
		xerror.Is(err, gitlaboauth.ErrAccountChanged) || xerror.Is(err, gitlaboauth.ErrInvalidGrant) {
		return authorization.ErrQueuedAuthorityLost
	}
	return err
}

// GitLabFileReadConfig derives a runtime destination from the exact saved GitLab project.
func GitLabFileReadConfig(raw []byte, access *GitLabFileRead) ([]byte, error) {
	saved, _, valid := managedGitLabFileRepository(raw)
	if !valid || access == nil {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	branch := strings.TrimSpace(saved.Repository.DefaultBranch)
	if branch == "" {
		branch = strings.TrimSpace(access.DefaultBranch)
	}
	config, err := json.Marshal(gitconnector.Config{RepoURL: saved.Repository.WebURL + ".git", DefaultBranch: branch, BasePath: saved.BasePath})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return config, nil
}
