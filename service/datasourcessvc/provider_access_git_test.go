package datasourcessvc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

const (
	providerAccessGitLabConfig = `{"repository":{"id":"42","name":"flows","full_name":"team/flows","web_url":"https://gitlab.com/team/flows"},"base_path":"data"}`
	providerAccessGitHubConfig = `{"repository":{"id":"42","name":"flows","full_name":"team/flows","web_url":"https://github.com/team/flows"},"base_path":"data"}`
)

func delegatedProviderAccessContext(t *testing.T) context.Context {
	p := authorization.DelegatedPrincipal{Organization: "acme", User: "reader"}
	scope := authorization.DelegationScopeKey(p.Source(), authorization.OperationBindProjectGitLabRepositorySetupSource)
	return authorization.WithDelegatedPrincipal(t.Context(), p, []string{scope}, func(context.Context, postgres.DBTX) error { return nil })
}

func newProviderAccessFixture(t *testing.T) (*service, *repods.DataSource, *fakeCredentialService) {
	t.Helper()
	expiry := time.Now().Add(time.Hour)
	ds := &repods.DataSource{
		Slug: "flows", Type: model.DataSourceTypeGitlab, IsActive: true, Config: []byte(providerAccessGitLabConfig), ReadOnly: true,
		Credential: &repods.CredentialMetadata{Slug: "grant", Status: "active", Kind: "oauth2_grant", Provider: "gitlab", Scopes: []string{"read_api", "read_repository"}, AccessTokenExpiresAt: &expiry, UpdatedAt: time.Now()},
	}
	ds.Credential.Account.ID = "17"
	repo := testutil.NewFakeDataSourceRepo()
	repo.FindBySlugFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug) (*repods.DataSource, error) {
		require.Equal(t, slug.Slug("acme"), org)
		require.Equal(t, ds.Slug, source)
		copyDS := *ds
		return &copyDS, nil
	}
	creds := newFakeCredentialService()
	return &service{txm: testutil.FakeTransactionManager{}, repo: repo, credentials: creds}, ds, creds
}

func TestProviderAccessGitLabAttachmentRejectsInvalidSourceAndGrant(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	attach := func() error {
		return s.AttachOrganizationGitLabConnection(t.Context(), "acme", "flows", model.SystemEventActor())
	}
	ds.Type = model.DataSourceTypeGit
	require.ErrorIs(t, attach(), ErrInvalidInput)
	ds.Type = model.DataSourceTypeGitlab
	ds.Config = []byte("{}")
	require.ErrorIs(t, attach(), ErrInvalidInput)
	ds.Config = []byte(providerAccessGitLabConfig)
	require.ErrorIs(t, attach(), credentialssvc.ErrCredentialNotFound)
	var conn credentialssvc.OrganizationGitLabConnection
	c.GetOrganizationGitLabConnectionFn = func(_ context.Context, org slug.Slug) (credentialssvc.OrganizationGitLabConnection, error) {
		require.Equal(t, slug.Slug("acme"), org)
		return conn, nil
	}
	require.ErrorIs(t, attach(), ErrInvalidInput)
	conn.Credential.Status = credentialssvc.CredentialStatusActive
	conn.Credential.Slug = "grant"
	ds.ReadOnly = false
	require.ErrorIs(t, attach(), ErrInvalidInput)
	conn.Credential.OAuth.Scopes = []string{"write_repository"}
	lookupErr := context.DeadlineExceeded
	c.resolveRepositoryFn = func(_ context.Context, p credentialssvc.ResolveProviderRepositoryParams) (credentialssvc.ProviderRepository, error) {
		require.Equal(t, "42", p.RepositoryID)
		return credentialssvc.ProviderRepository{ID: "42", WebURL: "https://gitlab.com/team/flows"}, lookupErr
	}
	require.ErrorIs(t, attach(), context.DeadlineExceeded)
	lookupErr = nil
	var raw []byte
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		if raw == nil {
			return credentialssvc.RuntimeCredential{}, context.Canceled
		}
		return credentialssvc.RuntimeCredential{PlaintextJSON: raw}, nil
	}
	require.ErrorIs(t, attach(), context.Canceled)
	raw = []byte("{}")
	require.ErrorIs(t, attach(), xerror.InvalidCredentials())
	raw = []byte(`{"access_token":"synthetic"}`)
	c.AttachOrganizationGitLabConnectionFn = func(_ context.Context, p credentialssvc.AttachOrganizationGitLabConnectionParams) error {
		require.Equal(t, credentialssvc.AttachOrganizationGitLabConnectionParams{OrganizationSlug: "acme", DataSourceSlug: "flows", ExpectedCredentialSlug: "grant", ExpectedRepositoryID: "42"}, p)
		return ErrConnectionTestConflict
	}
	require.ErrorIs(t, attach(), ErrConnectionTestConflict)
	for _, params := range []CreateParams{{Credentials: map[string]any{"token": "manual"}}, {ConfigJSON: []byte(`{"project_id":" "}`)}} {
		_, _, _, err := s.normalizeGitLabCreate(t.Context(), "acme", &params)
		require.ErrorIs(t, err, ErrInvalidInput)
	}
}

func TestProviderAccessGitLabSetupBindsReceiptAndCredentialVersion(t *testing.T) {
	s, _, c := newProviderAccessFixture(t)
	ctx := delegatedProviderAccessContext(t)
	var b gitLabSetupSource
	b.setup.Slug = "flows"
	b.setup.Status = model.ProjectRepositorySetupStatusRepositoryCreated
	b.setup.Request.Provider = model.DataSourceTypeGitlab
	b.setup.Request.Owner = "team"
	b.setup.Request.RepositoryName = "flows"
	b.setup.Request.TrackedBranch = "main"
	b.setup.RepositoryInstance = "https://gitlab.com"
	b.setup.RepositoryID = "42"
	b.setup.FirstCommitSHA = strings.Repeat("a", 40)
	params := CreateParams{Slug: "flows", Name: "flows"}
	run := func() error { _, _, _, _, err := s.normalizeGitLabSetupSource(ctx, "acme", &params, b); return err }
	require.ErrorIs(t, run(), authorization.ErrQueuedDelegationDenied)
	admission := context.Canceled
	b.admit = func(_ context.Context, org slug.Slug) error {
		require.Equal(t, slug.Slug("acme"), org)
		return admission
	}
	for _, url := range []string{"https://other.example/team/flows", "https://gitlab.com/team/other"} {
		b.setup.RepositoryURL = url
		require.ErrorIs(t, run(), authorization.ErrQueuedDelegationDenied)
	}
	b.setup.RepositoryURL = "https://gitlab.com/team/flows.git"
	require.ErrorIs(t, run(), context.Canceled)
	admission = nil
	require.ErrorIs(t, run(), credentialssvc.ErrCredentialNotFound)
	var conn credentialssvc.OrganizationGitLabConnection
	conn.Credential.Status = credentialssvc.CredentialStatusActive
	conn.Credential.Slug = "grant"
	conn.Credential.OAuth.Scopes = []string{"api"}
	c.GetOrganizationGitLabConnectionFn = func(context.Context, slug.Slug) (credentialssvc.OrganizationGitLabConnection, error) {
		return conn, nil
	}
	require.ErrorIs(t, run(), credentialssvc.ErrGitLabRepositoryGrantExpired)
	conn.Credential.OAuth.AccessTokenExpiresAt = time.Now().Add(time.Hour)
	version := credentialssvc.RuntimeCredentialVersion("grant", conn.Credential.UpdatedAt)
	var raw []byte
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.Equal(t, version, p.ExpectedVersion)
		require.Equal(t, b.setup.RepositoryInstance, p.ExpectedGitLabInstance)
		require.True(t, p.RequireUnexpired)
		if raw == nil {
			return credentialssvc.RuntimeCredential{}, context.Canceled
		}
		return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, PlaintextJSON: raw}, nil
	}
	require.ErrorIs(t, run(), context.Canceled)
	raw = []byte("{}")
	require.ErrorIs(t, run(), xerror.InvalidCredentials())
	raw = []byte(`{"access_token":"synthetic"}`)
	cfg, auth, grant, got, err := s.normalizeGitLabSetupSource(ctx, "acme", &params, b)
	require.NoError(t, err)
	require.Equal(t, slug.Slug("grant"), grant)
	require.Equal(t, version, got)
	require.JSONEq(t, `{"repo_url":"https://gitlab.com/team/flows.git","default_branch":"main"}`, string(cfg))
	require.JSONEq(t, `{"auth_type":"https","username":"oauth2","token":"synthetic"}`, string(auth))
	require.Equal(t, make([]byte, len(raw)), raw)
}

type delegatedBranchAdmissionExecutor struct{ GitBranchExecutor }

func (delegatedBranchAdmissionExecutor) SupportsDelegatedGitBranchListing() bool { return true }

func TestProviderAccessDelegatedGitAdmissionChecksExecutorSourceAndGrant(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ctx := delegatedProviderAccessContext(t)
	attach := func() error {
		return s.AttachOrganizationGitLabConnection(ctx, "acme", "flows", model.SystemEventActor())
	}
	list := func() error {
		branches, err := s.listDelegatedGitBranches(ctx, "acme", "flows")
		require.Empty(t, branches)
		return err
	}
	require.ErrorIs(t, attach(), connector.ErrConnectorUnavailable)
	require.ErrorIs(t, list(), connector.ErrConnectorUnavailable)
	s.gitBranchLister = delegatedBranchAdmissionExecutor{}
	ds.IsActive = false
	require.ErrorIs(t, list(), authorization.ErrQueuedAuthorityLost)
	ds.IsActive = true
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s.connectorRegistry = disabled
	require.ErrorIs(t, attach(), connector.ErrConnectorUnavailable)
	require.ErrorIs(t, list(), connector.ErrConnectorUnavailable)
	s.connectorRegistry = nil
	ds.Config = []byte(`{"repository":{"id":"42"}}`)
	require.ErrorIs(t, attach(), authorization.ErrQueuedAuthorityLost)
	ds.Config = []byte(providerAccessGitLabConfig)
	require.ErrorIs(t, attach(), authorization.ErrQueuedDelegationDenied)
	require.ErrorIs(t, list(), authorization.ErrQueuedDelegationDenied)
	req := DelegatedGitProjectSource{
		Project:     "demo",
		Source:      "flows",
		Branch:      "main",
		Repository:  "gitlab.com/team/flows",
		PipelineDir: "jobs",
		Git:         DelegatedGitBranchBinding{Operation: AdoptPipelineBackendOperation},
	}
	prepare := func() error {
		_, auth, b, err := (ServiceWithLogging{_base: s}).PrepareDelegatedProjectSource(ctx, "acme", req)
		require.Nil(t, b)
		require.Empty(t, auth.CredentialsJSON)
		return err
	}
	require.ErrorIs(t, req.VerifyTransaction(ctx, nil), authorization.ErrQueuedDelegationDenied)
	require.ErrorIs(t, prepare(), authorization.ErrQueuedDelegationDenied)
	ds.ReadOnly = false
	ds.Credential.Scopes = []string{"api", "write_repository"}
	ds.IsActive = false
	require.ErrorIs(t, prepare(), authorization.ErrQueuedAuthorityLost)
	ds.IsActive = true
	req.Repository = "gitlab.com/other/flows"
	require.ErrorIs(t, prepare(), authorization.ErrQueuedAuthorityLost)
	req.Repository = "gitlab.com/team/flows"
	s.connectorRegistry = disabled
	require.ErrorIs(t, prepare(), connector.ErrConnectorUnavailable)
	s.connectorRegistry = nil
	require.ErrorIs(t, prepare(), authorization.ErrQueuedDelegationDenied)
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	require.ErrorIs(t, prepare(), context.Canceled)
	req.Git.Operation = "unknown"
	require.ErrorIs(t, prepare(), authorization.ErrQueuedDelegationDenied)
}

type scopedGitHubTokenManager struct {
	fakeGitHubAppManager
	issue func(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error)
}

func (m *scopedGitHubTokenManager) TokenForRepositoryRead(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
	return m.issue(ctx, org, p)
}

func (m *scopedGitHubTokenManager) TokenForProposal(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
	return m.issue(ctx, org, p)
}

func TestProviderAccessGitHubFileReadRechecksInstallationAccount(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ds.Type = model.DataSourceTypeGithub
	ds.Config = []byte(providerAccessGitHubConfig)
	ds.Credential.Kind = "static_secret"
	m := &scopedGitHubTokenManager{}
	s.githubApps = m
	m.connection = &githubappsvc.Connection{InstallationID: 4, AccountID: 5, Repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "team/flows"}}}
	token := githubappsvc.InstallationToken{
		InstallationID:     4,
		AccountID:          5,
		RepositoryID:       42,
		RepositoryName:     "team/flows",
		Token:              "synthetic",
		ContentsPermission: "read",
		ExpiresAt:          time.Now().Add(time.Hour),
	}
	var issueErr error
	m.issue = func(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
		require.Equal(t, slug.Slug("acme"), org)
		require.Equal(t, int64(42), p.RepositoryID)
		require.Equal(t, "team/flows", p.RepositoryName)
		require.NoError(t, p.Authorize(ctx))
		return token, issueErr
	}
	version := gitHubFileReadCredentialVersion(ds)
	require.NotEmpty(t, version)
	read := func(want error) {
		ctx := WithGitHubFileRead(t.Context(), ds.Config, version, func(context.Context) error { return nil })
		auth, err := s.ResolveGitExecutionAuth(ctx, "acme", "flows")
		require.ErrorIs(t, err, want)
		if want != nil {
			require.Nil(t, auth)
			return
		}
		require.NotNil(t, auth.GitHubFileRead)
		require.Equal(t, model.GitHubFileReadBinding{InstallationID: 4, AccountID: 5}, auth.GitHubFileRead.Binding)
		require.JSONEq(t, `{"auth_type":"https","username":"x-access-token","token":"synthetic"}`, string(auth.CredentialsJSON))
		require.NoError(t, providercall.Check(ctx))
		m.connection.AccountID++
		require.ErrorIs(t, providercall.Check(ctx), authorization.ErrQueuedAuthorityLost)
	}
	issueErr = githubappsvc.ErrInvalidInstall
	read(authorization.ErrQueuedAuthorityLost)
	issueErr = context.Canceled
	read(context.Canceled)
	issueErr = nil
	token.ChecksPermission = "write"
	read(authorization.ErrQueuedAuthorityLost)
	token.ChecksPermission = ""
	read(nil)
	m.connection.AccountID = 5
	m.connection.SuspendedAt = new(time.Now())
	read(authorization.ErrQueuedAuthorityLost)
	require.ErrorIs(t, providercall.Check(WithGitHubFileRead(t.Context(), ds.Config, version, nil)), authorization.ErrQueuedAuthorityLost)
}

func TestProviderAccessProjectReadBindsManagedRemoteAndGrants(t *testing.T) {
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	b := &DelegatedGitProjectSource{Git: DelegatedGitBranchBinding{Operation: ImportODCSArtifactsOperation}}
	auth := GitExecutionAuth{CredentialsJSON: []byte(`{"auth_type":"https","username":"oauth2","token":"synthetic"}`)}
	bind := func(want error) {
		_, got, err := BindDelegatedProjectSourceRead(ctx, auth, b)
		require.ErrorIs(t, err, want)
		if want == nil {
			require.JSONEq(t, `{"repo_url":"https://gitlab.com/team/flows.git","default_branch":"main","base_path":"data"}`, string(got.ConfigJSON))
		}
	}
	denied := authorization.ErrQueuedDelegationDenied
	lost := authorization.ErrQueuedAuthorityLost
	bind(denied)
	b.ProjectGrant.TargetID = "project"
	b.Git.Authorization.TargetID = "source"
	b.PipelineDir = "jobs"
	bind(denied)
	b.PipelineDir = ""
	bind(lost)
	auth.DataSourceType = model.DataSourceTypeGithub
	b.Git.Config = []byte(providerAccessGitHubConfig)
	bind(lost)
	auth.GitHubFileRead = &GitHubFileReadAccess{}
	bind(lost)
	auth.DataSourceType = model.DataSourceTypeGit
	bind(lost)
	auth.GitHubFileRead = nil
	bind(lost)
	auth.DataSourceType = model.DataSourceTypeGitlab
	b.Git.Config = []byte(providerAccessGitLabConfig)
	bind(lost)
	auth.GitLabFileRead = &GitLabFileRead{AccountID: "17", DefaultBranch: "main"}
	bind(nil)
}

func TestProviderAccessGitLabFileReadChecksRenewalAndCloneDestination(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	for _, cfg := range []string{
		"{",
		strings.Replace(providerAccessGitLabConfig, "team/flows", "team/..", 1),
		strings.Replace(providerAccessGitLabConfig, "https://", "https://%", 1),
		strings.Replace(providerAccessGitLabConfig, ".com/", ".com/../", 1),
		strings.Replace(providerAccessGitLabConfig, "https:", "http:", 1),
	} {
		_, err := GitLabFileReadConfig([]byte(cfg), &GitLabFileRead{})
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	}
	version := gitLabFileReadCredentialVersion(ds)
	require.NotEmpty(t, version)
	runtime := credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, Version: version}
	var runtimeErr, acceptErr, dispatchErr error
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.Equal(t, version, p.ExpectedVersion)
		require.Equal(t, ds.Slug, p.Owner.DataSourceSlug)
		runtime.PlaintextJSON = []byte(`{"access_token":"synthetic"}`)
		return runtime, runtimeErr
	}
	repo := credentialssvc.ProviderRepository{ID: "42", FullName: "team/flows", WebURL: "https://gitlab.com/team/flows", DefaultBranch: "trunk"}
	c.resolveRepositoryWithTokenFn = func(_ context.Context, p credentialssvc.ResolveProviderRepositoryWithTokenParams) (credentialssvc.ProviderRepository, error) {
		require.Equal(t, "synthetic", p.AccessToken)
		require.Equal(t, "42", p.RepositoryID)
		return repo, nil
	}
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return dispatchErr })
	read := func(want error) {
		scoped := WithGitLabFileRead(ctx, ds.Config, version, "17", func(_ context.Context, v string) error { require.Equal(t, runtime.Version, v); return acceptErr })
		auth, err := s.ResolveGitExecutionAuth(scoped, "acme", "flows")
		require.ErrorIs(t, err, want)
		if want != nil {
			require.Nil(t, auth)
			return
		}
		require.Equal(t, &GitLabFileRead{AccountID: "17", DefaultBranch: "trunk"}, auth.GitLabFileRead)
		require.Equal(t, runtime.Version, auth.CredentialReference)
	}
	lost := authorization.ErrQueuedAuthorityLost
	runtimeErr = credentialssvc.ErrProviderGrantRevoked
	read(lost)
	runtimeErr = context.DeadlineExceeded
	read(context.DeadlineExceeded)
	runtimeErr = nil
	runtime.Version = "other/version"
	read(lost)
	runtime.Version = credentialssvc.RuntimeCredentialVersion("grant", ds.Credential.UpdatedAt.Add(time.Minute))
	acceptErr = context.Canceled
	read(context.Canceled)
	acceptErr = nil
	read(lost)
	repo.CloneURL = repo.WebURL + ".git"
	dispatchErr = context.Canceled
	read(context.Canceled)
	dispatchErr = nil
	read(nil)
}

func TestProviderAccessGitHubProofRequiresScopedChecksToken(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ds.Type = model.DataSourceTypeGithub
	ds.Config = []byte(providerAccessGitHubConfig)
	ds.Credential.Kind = "static_secret"
	binding := model.GitProviderBinding{
		Provider:             "github",
		GitHubInstallationID: 4,
		GitHubAccountID:      5,
		GitHubRepositoryName: "team/flows",
		ProviderRepositoryID: "42",
		ConfigDigest:         model.GitConfigurationHash(ds.Config),
		CredentialVersion:    gitHubFileReadCredentialVersion(ds),
	}
	var checkErr error
	read := func(want error) {
		ctx := WithGitProofPublicationCredential(t.Context(), binding, func(_ context.Context, v string) error {
			require.Equal(t, binding.CredentialVersion, v)
			return checkErr
		})
		auth, err := s.ResolveGitExecutionAuth(ctx, "acme", "flows")
		require.ErrorIs(t, err, want)
		if want != nil {
			require.Nil(t, auth)
			return
		}
		require.Equal(t, "team/flows", auth.ProviderAPI.RepositoryPath)
		require.Equal(t, int64(9), auth.ProviderAPI.GitHubAppID)
	}
	lost := authorization.ErrQueuedAuthorityLost
	read(lost)
	token := githubappsvc.InstallationToken{
		InstallationID:         4,
		AccountID:              5,
		AppID:                  9,
		Token:                  "synthetic",
		PullRequestsPermission: "read",
		ExpiresAt:              time.Now().Add(time.Hour),
	}
	var issueErr error
	s.githubApps = &scopedGitHubTokenManager{issue: func(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
		require.Equal(t, githubappsvc.RepositoryTokenProofChecks, p.Purpose)
		require.Equal(t, int64(42), p.RepositoryID)
		require.NoError(t, p.Authorize(ctx))
		return token, issueErr
	}}
	issueErr = githubappsvc.ErrInvalidInstall
	read(lost)
	issueErr = context.Canceled
	read(context.Canceled)
	issueErr = nil
	read(lost)
	token.ChecksPermission = "write"
	read(nil)
	checkErr = context.DeadlineExceeded
	read(context.DeadlineExceeded)
	ds.IsActive = false
	read(lost)
}

type boundProofWebhookManager struct{ noopGitLabWebhookManager }

func (boundProofWebhookManager) EnsureBound(context.Context, slug.Slug, slug.Slug, int64, string, string) error {
	return context.DeadlineExceeded
}

func TestProviderAccessGitLabWebhookChecksProjectBeforeDispatch(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ctx := delegatedProviderAccessContext(t)
	wrapper := ServiceWithLogging{_base: s}
	ensure := func(id string) error { return wrapper.EnsureDelegatedProofWebhook(ctx, "acme", ds.Slug, id) }
	require.ErrorIs(t, ensure("42"), xerror.Unavailable(xerror.DataSource))
	s.gitLabWebhooks = boundProofWebhookManager{}
	require.ErrorIs(t, ensure("0"), authorization.ErrQueuedAuthorityLost)
	require.ErrorIs(t, ensure("43"), authorization.ErrQueuedAuthorityLost)
	require.ErrorIs(t, ensure("42"), authorization.ErrQueuedDelegationDenied)
	ctx = providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	require.ErrorIs(t, ensure("42"), context.Canceled)
}

func TestProviderAccessSavedRemoteRejectsCredentialDriftAndClearsPayload(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ds.Type = model.DataSourceTypeGit
	ds.Credential.Kind = "static_secret"
	ds.Config = []byte(`{"repo_url":"https://github.com/team/flows.git"}`)
	ds.ReadOnly = false
	authority := model.PipelineProposalAuthorityPayload{
		PublicationMode:       model.PipelineProposalModeRepositoryCredential,
		AuthoritySource:       "git_data_source_credential",
		GitDataSourceSlug:     "flows",
		GitCredentialSlug:     "grant",
		GitCredentialRevision: ds.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano),
		GitConfigurationHash:  model.GitConfigurationHash(ds.Config),
	}
	ctx, version := WithGitBranchProposalCredential(t.Context(), authority, nil)
	read := func(want error) {
		auth, err := s.ResolveGitExecutionAuth(ctx, "acme", "flows")
		require.ErrorIs(t, err, want)
		require.Nil(t, auth)
	}
	var failure error
	var payload []byte
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.Equal(t, version(), p.ExpectedVersion)
		payload = []byte("sensitive")
		return credentialssvc.RuntimeCredential{PlaintextJSON: payload, Version: "other/version"}, failure
	}
	read(authorization.ErrQueuedAuthorityLost)
	require.Equal(t, make([]byte, len(payload)), payload)
	raw, err := s.resolveBoundStaticGitBranchCredential(ctx, "acme", ds, version())
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Nil(t, raw)
	require.Equal(t, make([]byte, len(payload)), payload)
	failure = context.Canceled
	read(context.Canceled)
	_, err = s.resolveBoundStaticGitBranchCredential(ctx, "acme", ds, version())
	require.ErrorIs(t, err, context.Canceled)
	failure = credentialssvc.ErrRuntimeCredentialChanged
	read(authorization.ErrQueuedAuthorityLost)
	ds.ReadOnly = true
	read(authorization.ErrQueuedAuthorityLost)
}

func TestProviderAccessGitDestinationChecksProviderAndRepository(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	binding := model.GitProviderBinding{Provider: "gitlab", ProviderRepositoryID: "42"}
	var repo credentialssvc.ProviderRepository
	c.resolveRepositoryWithTokenFn = func(context.Context, credentialssvc.ResolveProviderRepositoryWithTokenParams) (credentialssvc.ProviderRepository, error) {
		return repo, nil
	}
	payload := []byte(`{"auth_type":"https","token":"synthetic"}`)
	check := func(want error, path string) {
		var access GitProviderAPIAccess
		err := s.resolveGitProviderDestination(t.Context(), ds, binding, payload, &access)
		require.ErrorIs(t, err, want)
		require.Equal(t, path, access.RepositoryPath)
	}
	lost := authorization.ErrQueuedAuthorityLost
	check(lost, "")
	binding.ProviderRepositoryID = "43"
	check(lost, "")
	ds.Config = []byte(`{"repo_url":"https://github.com/team/flows.git"}`)
	check(lost, "")
	binding.Provider = "github"
	ds.Type = model.DataSourceTypeGithub
	check(nil, "team/flows")
	ds.Config = []byte("{")
	check(lost, "")
	payload = nil
	check(xerror.InvalidCredentials(), "")
}

func (m *scopedGitHubTokenManager) TokenForProjectCleanup(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
	return m.issue(ctx, org, p)
}

func TestProviderAccessGitHubReadProposalAndCleanupRejectInvalidBindings(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ds.Type = "github"
	ds.ReadOnly = false
	ds.Config = []byte(providerAccessGitHubConfig)
	ds.Credential.Kind = "static_secret"
	ds.Credential.Provider = ""
	version := gitHubFileReadCredentialVersion(ds)
	binding := model.GitProviderBinding{
		Provider:             "github",
		GitHubInstallationID: 4,
		GitHubAccountID:      5,
		GitHubRepositoryName: "team/flows",
		ProviderRepositoryID: "42",
		ConfigDigest:         model.GitConfigurationHash(ds.Config),
		CredentialVersion:    version,
	}
	proposal := model.GitHubProposalBinding{
		InstallationID:     "4",
		CredentialSlug:     "grant",
		CredentialRevision: ds.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano),
		ConfigurationHash:  binding.ConfigDigest,
		Repository:         "github.com/team/flows",
	}
	authority := model.PipelineProposalAuthorityPayload{ProviderAccountID: "5", ProviderRepositoryID: "42"}
	var checkErr error
	check := func(context.Context) error { return checkErr }
	lost := authorization.ErrQueuedAuthorityLost
	denied := ErrGitHubProposalCredentialDenied
	resolve := func(ctx context.Context, want error) {
		got, err := s.ResolveGitExecutionAuth(ctx, "acme", "flows")
		require.ErrorIs(t, err, want)
		require.Nil(t, got)
	}
	cleanup := WithProjectGitCleanupCredential(providercall.WithCheck(t.Context(), check), binding)
	propose := WithGitHubProposalCredential(t.Context(), authority, proposal, check)
	read := func(want error) { resolve(WithGitHubFileRead(t.Context(), ds.Config, version, check), want) }
	resolve(cleanup, lost)
	resolve(propose, denied)
	proposal.Repository = "gitlab.com/team/flows"
	resolve(WithGitHubProposalCredential(t.Context(), authority, proposal, check), denied)
	m := &scopedGitHubTokenManager{}
	s.githubApps = m
	m.connection = &githubappsvc.Connection{InstallationID: 4, AccountID: 5, Repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "team/flows"}}}
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s.connectorRegistry = disabled
	resolve(cleanup, connector.ErrConnectorUnavailable)
	resolve(propose, connector.ErrConnectorUnavailable)
	read(connector.ErrConnectorUnavailable)
	s.connectorRegistry = nil
	checkErr = context.Canceled
	resolve(cleanup, context.Canceled)
	read(context.Canceled)
	checkErr = nil
	m.getErr = context.DeadlineExceeded
	read(context.DeadlineExceeded)
	m.getErr = nil
	var issueErr error
	m.issue = func(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
		return githubappsvc.InstallationToken{}, issueErr
	}
	issueErr = githubappsvc.ErrInvalidInstall
	resolve(cleanup, lost)
	issueErr = context.Canceled
	resolve(cleanup, context.Canceled)
	resolve(propose, context.Canceled)
	issueErr = nil
	resolve(propose, denied)
	resolve(WithGitHubFileRead(t.Context(), ds.Config, "stale", check), lost)
	resolve(withGitHubFileRead(t.Context(), ds.Config, version, check, false, true), lost)
	s.githubApps = &m.fakeGitHubAppManager
	read(lost)
	_, _, err = s.resolveGitHubFileRead(t.Context(), "acme", ds.Config, model.GitHubFileReadBinding{})
	require.ErrorIs(t, err, lost)
	_, _, err = s.resolveGitHubFileRead(providercall.WithCheck(t.Context(), func(context.Context) error { return context.Canceled }), "acme", ds.Config, model.GitHubFileReadBinding{})
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.gitHubFileReadBinding(t.Context(), "acme", []byte("{"))
	require.ErrorIs(t, err, lost)
}

func TestProviderAccessGitLabExecutionRejectsChangedAuthorityAndDestination(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ds.ReadOnly = false
	ds.OrganizationGitLabConnection = true
	ds.Credential.Scopes = []string{"api", "write_repository"}
	version := gitLabFileReadCredentialVersion(ds)
	binding := model.GitProviderBinding{
		Provider:             "gitlab",
		GitLabAccountID:      "17",
		ProviderRepositoryID: "42",
		ConfigDigest:         model.GitConfigurationHash(ds.Config),
		CredentialVersion:    version,
	}
	authority := model.PipelineProposalAuthorityPayload{
		PublicationMode:       model.PipelineProposalModeOrganizationService,
		AuthoritySource:       model.PipelineProposalAuthoritySourceGitLabOAuth,
		ProviderAccountID:     "17",
		ExecutingPrincipalID:  "17",
		ProviderHost:          "gitlab.com",
		ProviderRepositoryID:  "42",
		GitRepository:         "gitlab.com/team/flows",
		GitDataSourceSlug:     "flows",
		GitCredentialSlug:     "grant",
		GitCredentialRevision: ds.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano),
		GitConfigurationHash:  binding.ConfigDigest,
	}
	var checkErr, acceptErr, runtimeErr error
	check := func(context.Context) error { return checkErr }
	accept := func(context.Context, string) error { return acceptErr }
	ctx := providercall.WithCheck(t.Context(), check)
	cleanup := WithProjectGitCleanupCredential(WithGitExecutionCredentialCheck(ctx, version, accept), binding)
	read := WithGitLabFileRead(ctx, ds.Config, version, "17", accept)
	proposal, _ := WithGitBranchProposalCredential(ctx, authority, accept)
	proof := WithGitProofPublicationCredential(ctx, binding, accept)
	resolve := func(ctx context.Context, want error) {
		got, err := s.ResolveGitExecutionAuth(ctx, "acme", "flows")
		require.ErrorIs(t, err, want)
		require.Nil(t, got)
	}
	lost := authorization.ErrQueuedAuthorityLost
	resolve(WithGitLabFileRead(ctx, ds.Config, version, "17", nil), lost)
	resolve(WithGitLabFileRead(ctx, ds.Config, version, "18", accept), lost)
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s.connectorRegistry = disabled
	for _, operation := range []context.Context{cleanup, read, proposal, proof} {
		resolve(operation, connector.ErrConnectorUnavailable)
	}
	s.connectorRegistry = nil
	checkErr = context.Canceled
	resolve(cleanup, context.Canceled)
	checkErr = nil
	acceptErr = context.Canceled
	resolve(proposal, context.Canceled)
	acceptErr = nil
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, Version: version, PlaintextJSON: []byte(`{"access_token":"synthetic","granted_scopes":["api","write_repository"]}`)}, runtimeErr
	}
	runtimeErr = credentialssvc.ErrRuntimeCredentialChanged
	resolve(cleanup, lost)
	resolve(proof, lost)
	runtimeErr = context.DeadlineExceeded
	resolve(proposal, context.DeadlineExceeded)
	runtimeErr = nil
	acceptErr = context.Canceled
	resolve(cleanup, context.Canceled)
	authority.ProviderHost = "other.example"
	wrongHost, _ := WithGitBranchProposalCredential(ctx, authority, accept)
	resolve(wrongHost, lost)

	// Keep the executor destination offline even if host validation regresses.
	saved := []byte(strings.Replace(providerAccessGitLabConfig, "gitlab.com", "127.0.0.1", 1))
	authority.GitRepository = "https://127.0.0.1/team/flows"
	authority.GitConfigurationHash = model.GitConfigurationHash(saved)
	request := GitExecutionAuth{
		GitWritable:           true,
		DataSourceType:        "gitlab",
		GitDataSourceSlug:     "flows",
		GitCredentialSlug:     "grant",
		GitCredentialRevision: authority.GitCredentialRevision,
		CredentialReference:   version,
		ConfigJSON:            saved,
		GitConfigurationHash:  authority.GitConfigurationHash,
		CredentialsJSON:       []byte(`{"auth_type":"https","username":"oauth2","token":"synthetic"}`),
		ProviderAPI: &GitProviderAPIAccess{
			OAuth:          true,
			RepositoryPath: "42",
			APIBaseURL:     "https://127.0.0.1/api/v4",
			ExpiresAt:      time.Now().Add(time.Hour),
		},
	}
	_, err = PrepareGitLabProposalExecutionAuth(ctx, request, authority)
	require.ErrorIs(t, err, lost)

	authority.ProviderHost = "127.0.0.1"
	validCredentials := request.CredentialsJSON
	request.CredentialsJSON = nil
	_, err = PrepareGitLabProposalExecutionAuth(ctx, request, authority)
	require.ErrorIs(t, err, lost)

	request.CredentialsJSON = validCredentials
	request.ConfigJSON = []byte("{")
	request.GitConfigurationHash = model.GitConfigurationHash(request.ConfigJSON)
	authority.GitConfigurationHash = request.GitConfigurationHash
	_, err = PrepareGitLabProposalExecutionAuth(ctx, request, authority)
	require.ErrorIs(t, err, lost)
}

func TestProviderAccessDelegatedGitOperationsPropagateMissingSource(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		return nil, ErrDataSourceNotFound
	}
	ctx := delegatedProviderAccessContext(t)
	require.ErrorIs(t, s.AttachOrganizationGitLabConnection(ctx, "acme", ds.Slug, model.SystemEventActor()), ErrDataSourceNotFound)
	_, err := s.listDelegatedGitBranches(ctx, "acme", ds.Slug)
	require.ErrorIs(t, err, ErrDataSourceNotFound)
	s.gitLabWebhooks = boundProofWebhookManager{}
	require.ErrorIs(t, s.EnsureDelegatedProofWebhook(ctx, "acme", ds.Slug, "42"), ErrDataSourceNotFound)
	_, _, _, err = s.PrepareDelegatedProjectSource(ctx, "acme", DelegatedGitProjectSource{Project: "demo", Source: ds.Slug, Repository: "gitlab.com/team/flows", Branch: "main", Git: DelegatedGitBranchBinding{Operation: ImportODCSArtifactsOperation}})
	require.ErrorIs(t, err, ErrDataSourceNotFound)
}
