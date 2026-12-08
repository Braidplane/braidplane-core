package datasourcessvc

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func (s *service) AttachOrganizationGitLabConnection(ctx context.Context, org, ds slug.Slug, actor model.EventActor) error {
	source, err := s.findRepoDataSource(ctx, org, ds)
	if err != nil {
		return err
	}
	if source.Type != model.DataSourceTypeGitlab {
		return ErrInvalidInput.Detail("Select a managed GitLab source.")
	}
	var config gitconnector.ProviderConfig
	if err := json.Unmarshal(source.Config, &config); err != nil || config.Repository.ID == "" {
		return ErrInvalidInput.Detail("Select a verified GitLab repository before attaching the organization connection.")
	}
	delegated := authorization.DelegatedSource(ctx) != ""
	params := credentialssvc.AttachOrganizationGitLabConnectionParams{
		OrganizationSlug: org, DataSourceSlug: ds, ExpectedRepositoryID: config.Repository.ID,
	}
	var input authorization.Input
	var authority mcpauth.QueuedAuthorization
	if delegated {
		if !s.SupportsDelegatedGitBranchListing() {
			return connector.ErrConnectorUnavailable
		}
		if err := s.connectorRegistry.Require(source.Type, storedConnectorMethod(source.Type, source.Credential)); err != nil {
			return err
		}
		_, issuer, valid := managedGitLabFileRepository(source.Config)
		if !valid {
			return authorization.ErrQueuedAuthorityLost
		}
		input = authorization.QueuedActorInput(authorization.Input{
			Operation: AttachGitLabConnectionOperation, OrgSlug: &org, Action: model.Update,
			Resource: model.ResourceDataSources, Target: model.AuthorizationTarget{Kind: "datasources", Slug: ds},
		}, authorization.DelegatedActor(ctx))
		authority, err = postgres.InRead(postgres.WithoutTransaction(ctx), s.txm, func(ctx context.Context, tx postgres.DBTX) (mcpauth.QueuedAuthorization, error) {
			return authorization.DelegatedProviderBinding(ctx, tx, input)
		})
		if err != nil {
			return err
		}
		connection, err := s.organizationGitLabForRepository(ctx, org, source.ReadOnly)
		if err != nil {
			return err
		}
		params.ExpectedCredentialSlug = connection.Credential.Slug
		params.ExpectedCredentialVersion = credentialssvc.RuntimeCredentialVersion(connection.Credential.Slug, connection.Credential.UpdatedAt)
		providerCtx := s.guardRepositorySource(ctx, org, source, input, authority)
		providerCtx = gitlaboauth.WithExpectedBaseURL(providerCtx, issuer)
		repository, err := s.credentials.ResolveProviderRepository(providerCtx, credentialssvc.ResolveProviderRepositoryParams{
			Owner:    credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org},
			Provider: "gitlab", RepositoryID: config.Repository.ID, AttachSource: ds, ExpectedVersion: params.ExpectedCredentialVersion,
		})
		if err != nil {
			return gitLabFileReadError(err)
		}
		if repository.ID != config.Repository.ID || repository.FullName != config.Repository.FullName ||
			repository.WebURL != config.Repository.WebURL || repository.CloneURL != config.Repository.WebURL+".git" {
			return authorization.ErrQueuedAuthorityLost
		}
	} else {
		selection, err := json.Marshal(map[string]string{"project_id": config.Repository.ID, "base_path": config.BasePath})
		if err != nil {
			return err
		}
		_, _, params.ExpectedCredentialSlug, err = s.normalizeGitLabCreate(ctx, org, &CreateParams{ConfigJSON: selection, ReadOnly: source.ReadOnly})
		if err != nil {
			return err
		}
	}

	var updated *repods.DataSource
	err = s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if delegated {
			if err := verifyRepositoryProbeBinding(ctx, tx, input, authority); err != nil {
				return err
			}
		}
		if err := s.credentials.AttachOrganizationGitLabConnection(ctx, params); err != nil {
			return err
		}
		var err error
		updated, err = s.repo.FindBySlug(ctx, tx, org, ds)
		if err != nil {
			return err
		}
		if delegated && (updated.ConnectionTestRevision != source.ConnectionTestRevision+1 || updated.ReadOnly != source.ReadOnly ||
			model.GitConfigurationHash(updated.Config) != model.GitConfigurationHash(source.Config)) {
			return ErrConnectionTestConflict
		}
		return s.recordDataSourceEvent(ctx, tx, org, actor, updated, model.EventActionUpdate)
	})
	if err != nil {
		return err
	}
	if delegated {
		_, err := s.runDelegatedGitRead(ctx, org, updated, input, authority)
		return err
	}
	return s.TestExistingConnection(ctx, org, ds)
}

func (s *service) normalizeGitLabCreate(ctx context.Context, org slug.Slug, params *CreateParams) ([]byte, []byte, slug.Slug, error) {
	var config struct {
		ProjectID string `json:"project_id"`
		BasePath  string `json:"base_path"`
	}
	if len(params.Credentials) != 0 {
		return nil, nil, "", ErrInvalidInput.Detail("Use Generic Git for manual GitLab credentials.")
	}
	if err := json.Unmarshal(params.ConfigJSON, &config); err != nil || strings.TrimSpace(config.ProjectID) == "" {
		return nil, nil, "", ErrInvalidInput.Detail("Select a GitLab repository from the organization connection.")
	}
	connection, err := s.organizationGitLabForRepository(ctx, org, params.ReadOnly)
	if err != nil {
		return nil, nil, "", err
	}
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
	repository, err := s.credentials.ResolveProviderRepository(ctx, credentialssvc.ResolveProviderRepositoryParams{Owner: owner, Provider: "gitlab", RepositoryID: config.ProjectID})
	if err != nil {
		return nil, nil, "", err
	}
	runtime, err := s.credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: owner})
	if err != nil {
		return nil, nil, "", err
	}
	var tokens credentialssvc.OAuthTokenSet
	if err := json.Unmarshal(runtime.PlaintextJSON, &tokens); err != nil || tokens.AccessToken == "" {
		return nil, nil, "", xerror.InvalidCredentials()
	}
	params.ConfigJSON, err = json.Marshal(gitconnector.ProviderConfig{Repository: gitconnector.ProviderRepository{ID: repository.ID, Name: repository.Name, FullName: repository.FullName, WebURL: repository.WebURL, DefaultBranch: repository.DefaultBranch}, BasePath: config.BasePath})
	if err != nil {
		return nil, nil, "", err
	}
	configJSON, err := json.Marshal(gitconnector.Config{RepoURL: repository.CloneURL, DefaultBranch: repository.DefaultBranch, BasePath: config.BasePath})
	if err != nil {
		return nil, nil, "", err
	}
	credentialsJSON, err := json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Username: "oauth2", Token: tokens.AccessToken})
	return configJSON, credentialsJSON, connection.Credential.Slug, err
}

func (s *service) organizationGitLabForRepository(ctx context.Context, org slug.Slug, readOnly bool) (credentialssvc.OrganizationGitLabConnection, error) {
	connection, err := s.credentials.GetOrganizationGitLabConnection(ctx, org)
	if err != nil {
		return credentialssvc.OrganizationGitLabConnection{}, err
	}
	if connection.Credential.Status != credentialssvc.CredentialStatusActive {
		return credentialssvc.OrganizationGitLabConnection{}, ErrInvalidInput.Detail("Connect GitLab in organization settings before creating a managed source.")
	}
	if !readOnly && !slices.Contains(connection.Credential.OAuth.Scopes, "write_repository") && !slices.Contains(connection.Credential.OAuth.Scopes, "api") {
		return credentialssvc.OrganizationGitLabConnection{}, ErrInvalidInput.Detail("The organization GitLab connection permits reads only. Choose read-only or reconnect with Git write permission.")
	}
	return connection, nil
}

type gitLabSetupSourceKey struct{}

type gitLabSetupSource struct {
	setup model.ProjectRepositorySetup
	admit func(context.Context, slug.Slug) error
}

// WithGitLabSetupSource supplies the provider receipt and admission check held by the setup operation.
func WithGitLabSetupSource(ctx context.Context, setup model.ProjectRepositorySetup, admit func(context.Context, slug.Slug) error) context.Context {
	return context.WithValue(ctx, gitLabSetupSourceKey{}, gitLabSetupSource{setup: setup, admit: admit})
}

func (s *service) normalizeGitLabSetupSource(ctx context.Context, org slug.Slug, params *CreateParams, binding gitLabSetupSource) ([]byte, []byte, slug.Slug, string, error) {
	setup := binding.setup
	if !authorization.DelegatedForOrganization(ctx, org) ||
		!authorization.DelegatedOperationInScope(ctx, authorization.OperationBindProjectGitLabRepositorySetupSource) ||
		setup.Status < model.ProjectRepositorySetupStatusRepositoryCreated || setup.Request.Provider != model.DataSourceTypeGitlab ||
		params.Slug != setup.Slug || params.Name != setup.Request.RepositoryName || len(params.Credentials) != 0 || params.ReadOnly || binding.admit == nil {
		return nil, nil, "", "", authorization.ErrQueuedDelegationDenied
	}
	web, err := url.Parse(setup.RepositoryURL)
	instance, instanceErr := url.Parse(setup.RepositoryInstance)
	if err != nil || instanceErr != nil || web.Scheme != "https" || instance.Scheme != web.Scheme ||
		instance.Hostname() == "" || !strings.EqualFold(web.Host, instance.Host) || web.User != nil ||
		web.RawQuery != "" || web.ForceQuery || web.Fragment != "" || instance.User != nil ||
		instance.RawQuery != "" || instance.ForceQuery || instance.Fragment != "" {
		return nil, nil, "", "", authorization.ErrQueuedDelegationDenied
	}
	if strings.EqualFold(web.Host, "gitlab.com") {
		web.Path = strings.TrimSuffix(web.Path, ".git")
		web.RawPath = strings.TrimSuffix(web.RawPath, ".git")
	}
	relative, ok := strings.CutPrefix(web.EscapedPath(), strings.TrimRight(instance.EscapedPath(), "/")+"/")
	fullName, err := url.PathUnescape(relative)
	if !ok || err != nil || !strings.EqualFold(fullName, setup.Request.Owner+"/"+setup.Request.RepositoryName) ||
		setup.RepositoryID == "" || setup.FirstCommitSHA == "" {
		return nil, nil, "", "", authorization.ErrQueuedDelegationDenied
	}
	if err := binding.admit(ctx, org); err != nil {
		return nil, nil, "", "", err
	}
	connection, err := s.organizationGitLabForRepository(ctx, org, false)
	if err != nil {
		return nil, nil, "", "", err
	}
	credential := connection.Credential
	if !credential.OAuth.AccessTokenExpiresAt.After(time.Now()) {
		return nil, nil, "", "", credentialssvc.ErrGitLabRepositoryGrantExpired
	}
	version := credentialssvc.RuntimeCredentialVersion(credential.Slug, credential.UpdatedAt)
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
	runtime, err := s.credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{
		Owner: owner, ExpectedVersion: version, ExpectedGitLabInstance: setup.RepositoryInstance, RequireUnexpired: true,
	})
	if err != nil {
		return nil, nil, "", "", err
	}
	defer clear(runtime.PlaintextJSON)
	var tokens credentialssvc.OAuthTokenSet
	if runtime.Kind != credentialssvc.CredentialKindOAuth2Grant || json.Unmarshal(runtime.PlaintextJSON, &tokens) != nil || tokens.AccessToken == "" {
		return nil, nil, "", "", xerror.InvalidCredentials()
	}

	params.ConfigJSON, err = json.Marshal(gitconnector.ProviderConfig{Repository: gitconnector.ProviderRepository{
		ID: setup.RepositoryID, Name: setup.Request.RepositoryName, FullName: fullName, WebURL: web.String(), DefaultBranch: setup.Request.TrackedBranch,
	}})
	if err != nil {
		return nil, nil, "", "", err
	}
	configJSON, err := json.Marshal(gitconnector.Config{RepoURL: web.String() + ".git", DefaultBranch: setup.Request.TrackedBranch})
	if err != nil {
		return nil, nil, "", "", err
	}
	credentialsJSON, err := json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Username: "oauth2", Token: tokens.AccessToken})
	return configJSON, credentialsJSON, credential.Slug, version, err
}
