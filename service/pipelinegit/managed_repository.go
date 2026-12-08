package pipelinegit

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type managedRepositoryCredentials interface {
	GetOrganizationGitLabConnection(context.Context, slug.Slug) (credentialssvc.OrganizationGitLabConnection, error)
	ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error)
}

// ManagedRepositoryBootstrapper uses the organization grant before a repository source exists.
type ManagedRepositoryBootstrapper struct {
	credentials managedRepositoryCredentials
	config      gitprovider.Config
}

func NewManagedRepositoryBootstrapper(credentials managedRepositoryCredentials, config gitprovider.Config) (*ManagedRepositoryBootstrapper, error) {
	if credentials == nil {
		return nil, xerror.ExecutionUnavailable().Detail("managed repository credentials are required")
	}
	return &ManagedRepositoryBootstrapper{credentials: credentials, config: config}, nil
}

// GitLabRepositoryInstance is the configured instance used for setup and recovery.
func (b *ManagedRepositoryBootstrapper) GitLabRepositoryInstance() (string, error) {
	instance := strings.TrimSuffix(strings.TrimRight(strings.TrimSpace(b.config.BaseURL), "/"), "/api/v4")
	if instance == "" {
		instance = "https://gitlab.com"
	}
	endpoint, err := url.Parse(instance)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" ||
		endpoint.ForceQuery || endpoint.Fragment != "" {
		return "", credentialssvc.ErrGitLabRepositoryGrantUnverified
	}
	return instance, nil
}

func (b *ManagedRepositoryBootstrapper) BootstrapGitLabRepository(ctx context.Context, org slug.Slug, request gitprovider.RepositoryBootstrapRequest) (*gitprovider.RepositoryBootstrapResult, error) {
	delegated := authorization.DelegatedSource(ctx) != ""
	// A stored setup marker keeps partial delegated creation resumable.
	if delegated && (!authorization.DelegatedForOrganization(ctx, org) || !providercall.HasCheck(ctx) ||
		strings.TrimSpace(request.Marker) == "") {
		return nil, authorization.ErrQueuedDelegationDenied
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	connection, err := b.credentials.GetOrganizationGitLabConnection(ctx, org)
	if err != nil {
		return nil, err
	}
	saved := connection.Credential
	if delegated && saved.OAuth.AccessTokenExpiresAt.IsZero() {
		return nil, credentialssvc.ErrGitLabRepositoryGrantUnverified
	}
	if !gitLabRepositoryWriter(saved) {
		return nil, xerror.InvalidCredentials().Detail("Reconnect the organization GitLab connection with API write permission before creating a private repository.")
	}
	instance, err := b.GitLabRepositoryInstance()
	if err != nil {
		return nil, err
	}
	if request.ExpectedInstance != "" && request.ExpectedInstance != instance {
		return nil, credentialssvc.ErrGitLabRepositoryGrantUnverified
	}
	version := credentialssvc.RuntimeCredentialVersion(saved.Slug, saved.UpdatedAt)
	runtime, err := b.credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{
		Owner:           credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org},
		ExpectedVersion: version, ExpectedGitLabInstance: instance, RequireUnexpired: delegated,
	})
	if err != nil {
		return nil, err
	}
	defer clear(runtime.PlaintextJSON)
	var token struct {
		AccessToken string `json:"access_token"`
	}
	if runtime.Kind != credentialssvc.CredentialKindOAuth2Grant || json.Unmarshal(runtime.PlaintextJSON, &token) != nil || strings.TrimSpace(token.AccessToken) == "" {
		return nil, xerror.InvalidCredentials().Detail("The organization GitLab grant is unavailable; reconnect GitLab.")
	}
	guarded := providercall.WithCheck(ctx, func(callCtx context.Context) error {
		if err := providercall.Check(ctx); err != nil {
			return err
		}
		connection, err := b.credentials.GetOrganizationGitLabConnection(callCtx, org)
		if err != nil {
			return err
		}
		current := connection.Credential
		if !gitLabRepositoryWriter(current) || current.Slug != saved.Slug || current.OAuth.Provider != saved.OAuth.Provider ||
			current.OAuth.Account.ID != saved.OAuth.Account.ID || runtime.Version != credentialssvc.RuntimeCredentialVersion(current.Slug, current.UpdatedAt) ||
			(delegated && runtime.Version != version) {
			return credentialssvc.ErrRuntimeCredentialChanged
		}
		if !current.OAuth.AccessTokenExpiresAt.IsZero() && !current.OAuth.AccessTokenExpiresAt.After(time.Now()) {
			return credentialssvc.ErrGitLabRepositoryGrantExpired
		}
		return nil
	})
	if err := providercall.Check(guarded); err != nil {
		return nil, err
	}
	fullName := request.Owner + "/" + request.Name
	client, err := gitlabprovider.NewOAuth(guarded, b.config, gitprovider.Credentials{Token: token.AccessToken}, gitprovider.RepositoryRef{Provider: repostore.ProviderGitLab, Owner: request.Owner, Name: request.Name, ProjectPath: fullName, FullName: fullName})
	if err != nil {
		return nil, err
	}
	result, err := client.BootstrapRepository(guarded, request)
	if result != nil {
		result.VerifiedInstance = instance
	}
	return result, err
}

func gitLabRepositoryWriter(credential credentialssvc.CredentialMetadata) bool {
	return credential.Kind == credentialssvc.CredentialKindOAuth2Grant &&
		credential.Status == credentialssvc.CredentialStatusActive && credential.OAuth.Provider == "gitlab" &&
		credential.OAuth.RevokedAt == nil && slices.Contains(credential.OAuth.Scopes, "api")
}
