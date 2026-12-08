package datasourcessvc

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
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
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

type gitProviderCredentialKey struct{}

type projectGitCleanupCredentialKey struct{}

// WithProjectGitCleanupCredential pins credential resolution to the source retained by the cleanup job.
func WithProjectGitCleanupCredential(ctx context.Context, binding model.GitProviderBinding) context.Context {
	return context.WithValue(ctx, projectGitCleanupCredentialKey{}, binding)
}

type gitExecutionCredentialKey struct{}

type gitExecutionCredentialCheck struct {
	version string
	accept  func(context.Context, string) error
}

// WithGitExecutionCredentialCheck preserves the admitted credential through an authorized renewal.
func WithGitExecutionCredentialCheck(ctx context.Context, version string, accept func(context.Context, string) error) context.Context {
	return context.WithValue(ctx, gitExecutionCredentialKey{}, gitExecutionCredentialCheck{version: version, accept: accept})
}

type gitProviderCredential struct {
	binding model.GitProviderBinding
	purpose githubappsvc.RepositoryTokenPurpose
	version string
	expires time.Time
}

// GitProviderAPIAccess specifies the destination of a guarded API call.
type GitProviderAPIAccess struct {
	RepositoryPath string    `json:"repository_path"`
	APIBaseURL     string    `json:"api_base_url,omitempty"`
	OAuth          bool      `json:"oauth,omitempty"`
	ExpiresAt      time.Time `json:"expires_at"`
	GitHubAppID    int64     `json:"github_app_id,omitempty"`
}

func WithGitProposalRefreshCredential(ctx context.Context, binding model.GitProposalRefreshBinding, check func(context.Context, string) error) (context.Context, func() string) {
	ctx, guard := withGitProviderCredential(ctx, binding.GitProviderBinding, githubappsvc.RepositoryTokenProposalRead, check)
	return ctx, func() string { return guard.version }
}

func WithGitProofPublicationCredential(ctx context.Context, binding model.GitProviderBinding, check func(context.Context, string) error) context.Context {
	ctx, _ = withGitProviderCredential(ctx, binding, githubappsvc.RepositoryTokenProofChecks, check)
	return ctx
}

func withGitProviderCredential(ctx context.Context, binding model.GitProviderBinding, purpose githubappsvc.RepositoryTokenPurpose, check func(context.Context, string) error) (context.Context, *gitProviderCredential) {
	guard := &gitProviderCredential{binding: binding, version: binding.CredentialVersion, purpose: purpose}
	ctx = context.WithValue(ctx, gitProviderCredentialKey{}, guard)
	ctx = providercall.WithCheck(ctx, func(ctx context.Context) error {
		if !guard.expires.IsZero() && !guard.expires.After(time.Now()) {
			return authorization.ErrQueuedAuthorityLost
		}
		return check(postgres.WithoutTransaction(ctx), guard.version)
	})
	return ctx, guard
}

func HasGitProposalRefreshCredential(ctx context.Context, binding model.GitProposalRefreshBinding) bool {
	guard, ok := ctx.Value(gitProviderCredentialKey{}).(*gitProviderCredential)
	return ok && guard.purpose == githubappsvc.RepositoryTokenProposalRead && guard.binding == binding.GitProviderBinding && providercall.HasCheck(ctx)
}

func (s *service) resolveBoundGitProviderAuth(ctx context.Context, org slug.Slug, ds *repods.DataSource, guard *gitProviderCredential) (*GitExecutionAuth, error) {
	binding := guard.binding
	if !ds.IsActive || ds.Type.String() != binding.Provider || ds.Credential == nil || ds.Credential.Status != "active" || ds.Credential.RevokedAt != nil ||
		model.GitConfigurationHash(ds.Config) != binding.ConfigDigest || credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, ds.Credential.UpdatedAt) != guard.version {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(ds.Type, storedConnectorMethod(ds.Type, ds.Credential)); err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	access := &GitProviderAPIAccess{}
	var payload []byte
	var err error
	if binding.GitHubInstallationID > 0 {
		payload, err = s.resolveBoundGitHubToken(ctx, org, binding, guard.purpose, access)
		guard.expires = access.ExpiresAt
	} else {
		if managed, ok := managedProviderGitConfig(ds); ok && ds.Type == model.DataSourceTypeGitlab {
			apiBaseURL, err := managedGitLabAPIBaseURL(managed.Repository)
			if err != nil {
				return nil, err
			}
			ctx = gitlaboauth.WithExpectedBaseURL(ctx, strings.TrimSuffix(apiBaseURL.String(), "/api/v4"))
		}
		payload, guard.version, err = s.resolveVersionedCredentialPayload(ctx, org, ds, guard.version)
		if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) || xerror.Is(err, gitlaboauth.ErrDestinationChanged) {
			return nil, authorization.ErrQueuedAuthorityLost
		}
		if err == nil {
			if err = providercall.Check(ctx); err == nil {
				err = s.resolveGitProviderDestination(ctx, ds, binding, payload, access)
			}
		}
	}
	if err == nil {
		err = providercall.Check(ctx)
	}
	if err != nil {
		clear(payload)
		if xerror.Is(err, gitlaboauth.ErrDestinationChanged) {
			return nil, authorization.ErrQueuedAuthorityLost
		}
		return nil, err
	}
	return &GitExecutionAuth{
		GitConfigurationHash: binding.ConfigDigest, GitDataSourceSlug: ds.Slug.String(),
		CredentialReference: guard.version, DataSourceType: ds.Type, CredentialsJSON: payload, ProviderAPI: access,
	}, nil
}

func (s *service) resolveBoundGitHubToken(ctx context.Context, org slug.Slug, binding model.GitProviderBinding, purpose githubappsvc.RepositoryTokenPurpose, access *GitProviderAPIAccess) ([]byte, error) {
	repositoryID, _ := strconv.ParseInt(binding.ProviderRepositoryID, 10, 64)
	manager, ok := s.githubApps.(interface {
		TokenForProposal(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error)
	})
	if !ok || binding.Provider != "github" || repositoryID <= 0 {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	token, err := manager.TokenForProposal(ctx, org, githubappsvc.ProposalTokenScope{
		InstallationID: binding.GitHubInstallationID, AccountID: binding.GitHubAccountID, RepositoryID: repositoryID,
		RepositoryName: binding.GitHubRepositoryName, Purpose: purpose, Authorize: providercall.Check,
	})
	if xerror.Is(err, githubappsvc.ErrInvalidInstall) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, err
	}
	if token.InstallationID != binding.GitHubInstallationID || token.AccountID != binding.GitHubAccountID || token.PullRequestsPermission != "read" ||
		(purpose == githubappsvc.RepositoryTokenProofChecks && (token.ChecksPermission != "write" || token.AppID <= 0)) ||
		token.Token == "" || !token.ExpiresAt.After(time.Now()) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	access.RepositoryPath, access.ExpiresAt = binding.GitHubRepositoryName, token.ExpiresAt
	access.GitHubAppID = token.AppID
	return json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Token: token.Token})
}

func (s *service) resolveGitProviderDestination(ctx context.Context, ds *repods.DataSource, binding model.GitProviderBinding, payload []byte, access *GitProviderAPIAccess) error {
	var creds gitconnector.Credentials
	if err := json.Unmarshal(payload, &creds); err != nil || creds.AuthType != gitconnector.AuthTypeHTTPS || strings.TrimSpace(creds.Token) == "" {
		return xerror.InvalidCredentials().Detail("provider token is required for proposal refresh")
	}
	access.OAuth = ds.Credential.Kind == credentialssvc.CredentialKindOAuth2Grant.String()
	if managed, ok := managedProviderGitConfig(ds); ok {
		if ds.Type != model.DataSourceTypeGitlab || managed.Repository.ID != binding.ProviderRepositoryID {
			return authorization.ErrQueuedAuthorityLost
		}
		repo, apiBaseURL, err := s.resolveManagedGitLabDestination(ctx, managed.Repository, creds.Token)
		if err != nil {
			return err
		}
		access.RepositoryPath, access.APIBaseURL = repo.ID, apiBaseURL
		return nil
	}
	var config gitconnector.Config
	if err := json.Unmarshal(ds.Config, &config); err != nil {
		return authorization.ErrQueuedAuthorityLost
	}
	repositoryPath, ok := strings.CutPrefix(repostore.NormalizeRemoteURL(config.RepoURL), binding.Provider+".com/")
	if !ok || repositoryPath == "" {
		return authorization.ErrQueuedAuthorityLost
	}
	access.RepositoryPath = repositoryPath
	return nil
}

func (s *service) resolveManagedGitLabDestination(ctx context.Context, saved gitconnector.ProviderRepository, token string) (credentialssvc.ProviderRepository, string, error) {
	apiBaseURL, err := managedGitLabAPIBaseURL(saved)
	if err != nil {
		return credentialssvc.ProviderRepository{}, "", err
	}
	repo, err := s.credentials.ResolveProviderRepositoryWithToken(ctx, credentialssvc.ResolveProviderRepositoryWithTokenParams{
		Provider: "gitlab", AccessToken: token, RepositoryID: saved.ID,
	})
	if err != nil {
		return credentialssvc.ProviderRepository{}, "", err
	}
	if repo.ID != saved.ID || repo.FullName == "" || repo.FullName != saved.FullName || repo.WebURL != saved.WebURL {
		return credentialssvc.ProviderRepository{}, "", authorization.ErrQueuedAuthorityLost
	}
	return repo, apiBaseURL.String(), nil
}

func managedGitLabAPIBaseURL(saved gitconnector.ProviderRepository) (*url.URL, error) {
	destination, err := url.Parse(saved.WebURL)
	if err != nil || destination.Scheme != "https" || destination.User != nil || destination.Hostname() == "" || destination.ForceQuery || destination.RawQuery != "" || destination.Fragment != "" ||
		saved.FullName == "" || !strings.HasSuffix(destination.Path, "/"+saved.FullName) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	destination.Path = strings.TrimSuffix(destination.Path, "/"+saved.FullName) + "/api/v4"
	destination.RawPath = ""
	return destination, nil
}
