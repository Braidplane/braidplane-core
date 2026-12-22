package datasourcessvc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

// Return synthetic rows at the SQLC boundary so the service runs its real
// permission checks on every read, including checks after dispatch.
type sourceGrantRows struct {
	postgres.DBTX
	t           *testing.T
	scopes      []string
	fail        string
	sourceID    string
	permissions []string
}

type sourceGrantRow func([]any) error

func (r sourceGrantRow) Scan(dest ...any) error { return r(dest) }

func (db *sourceGrantRows) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	name := strings.Fields(query)[2]
	return sourceGrantRow(func(dst []any) error {
		if name == db.fail {
			return pgx.ErrNoRows
		}
		switch name {
		case "ResolveAuthorizationFacts":
			require.Equal(db.t, []any{"acme", "reader", ""}, args[:3])
			id := db.sourceID
			if args[3] == "projects" {
				require.Equal(db.t, "demo", args[4])
				id = "projects:14"
			} else {
				require.Equal(db.t, []any{"datasources", "flows"}, args[3:5])
			}
			raw, err := json.Marshal(model.AuthorizationFacts{
				Valid: true, PrincipalID: "member:7", OrganizationID: "tenant", TargetID: id,
				Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "tenant", Permissions: db.permissions}},
			})
			*dst[0].(*[]byte) = raw
			return err
		case "AuthenticateMCPOAuthAccessToken":
			require.Equal(db.t, []any{"synthetic", "issuer", "audience"}, args)
			*dst[0].(*int64) = 9
			*dst[4].(*string) = "reader"
			*dst[5].(*string) = "acme"
			*dst[7].(*int32) = 7
			*dst[8].(*[]string) = db.scopes
		case "FindProjectBySlug", "FindProjectBySlugForUpdate":
			require.Equal(db.t, []any{slug.Slug("acme"), slug.Slug("demo")}, args)
		case "LockProjectGitDataSource":
			require.Equal(db.t, []any{slug.Slug("flows"), slug.Slug("acme")}, args)
		case "LockMCPTenantGrantUse":
			require.Equal(db.t, []any{"synthetic", int64(9), "issuer", "audience"}, args)
		case "LockGitHubAppRepositoryBinding":
			require.Equal(db.t, []any{slug.Slug("acme"), int64(4), int64(5), int64(42), "team/flows"}, args)
		default:
			db.t.Fatalf("unexpected query %s", name)
		}
		return nil
	})
}

func newSourceGrant(t *testing.T, s *service, operations ...string) (context.Context, *sourceGrantRows) {
	t.Helper()
	p := authorization.DelegatedPrincipal{Organization: "acme", User: "reader", PrincipalID: "member:7"}
	db := &sourceGrantRows{t: t, sourceID: "datasources:21", permissions: []string{"datasources:read", "datasources:update", "projects:update", "pipelines:update"}}
	for _, op := range operations {
		db.scopes = append(db.scopes, authorization.DelegationScopeKey(p.Source(), op))
	}
	ctx := authorization.WithDelegatedPrincipal(t.Context(), p, db.scopes, func(context.Context, postgres.DBTX) error { return nil })
	s.txm = testutil.FakeTransactionManager{Tx: db}
	return authorization.WithDelegatedCredential(ctx, 9, "issuer", "audience", "synthetic"), db
}

func savedSourceRemote(ds *repods.DataSource, c *fakeCredentialService) {
	ds.Type = model.DataSourceTypeGit
	ds.ReadOnly = false
	ds.Config = []byte(`{"repo_url":"https://git.example.test/team/flows.git"}`)
	ds.Credential.Kind = "static_secret"
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{Version: p.ExpectedVersion, PlaintextJSON: []byte(`{"auth_type":"https","token":"synthetic"}`)}, nil
	}
}

func adoptionSourceRequest(repository string) DelegatedGitProjectSource {
	return DelegatedGitProjectSource{
		Project: "demo", Source: "flows", Branch: "main", Repository: repository, PipelineDir: "jobs",
		Git: DelegatedGitBranchBinding{Operation: AdoptPipelineBackendOperation},
	}
}

func TestDelegatedSourceProjectAdoptionRechecksLockedGrants(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	savedSourceRemote(ds, c)
	ctx, db := newSourceGrant(t, s, AdoptPipelineBackendOperation)
	req := adoptionSourceRequest("https://git.example.test/team/flows.git")
	guarded, auth, bound, err := s.PrepareDelegatedProjectSource(ctx, "acme", req)
	require.NoError(t, err)
	require.NotEmpty(t, auth.CredentialsJSON)
	require.Equal(t, "projects:14", bound.ProjectGrant.TargetID)
	require.Equal(t, "datasources:21", bound.Git.Authorization.TargetID)
	require.NoError(t, bound.VerifyTransaction(guarded, db))
	for _, tc := range []struct {
		name string
		want error
	}{
		{"FindProjectBySlugForUpdate", projects.ErrNotFound},
		{"LockProjectGitDataSource", repods.ErrDataSourceNotFound},
		{"LockMCPTenantGrantUse", authorization.ErrQueuedAuthorityLost},
		{"FindProjectBySlug", projects.ErrNotFound},
	} {
		db.fail = tc.name
		require.ErrorIs(t, bound.VerifyTransaction(guarded, db), tc.want, tc.name)
	}
	db.fail = ""
	db.sourceID = "datasources:22"
	require.ErrorIs(t, bound.VerifyTransaction(guarded, db), authorization.ErrQueuedAuthorityLost)
	db.sourceID = "datasources:21"
	db.scopes = nil
	require.ErrorIs(t, providercall.Check(guarded), authorization.ErrQueuedAuthorityLost)
}

type scopedBranchRead func(context.Context, GitBranchRequest) ([]DataSourceBranch, error)

func (scopedBranchRead) SupportsDelegatedGitBranchListing() bool { return true }
func (read scopedBranchRead) ListGitBranches(ctx context.Context, r GitBranchRequest) ([]DataSourceBranch, error) {
	return read(ctx, r)
}

func TestDelegatedSourceBranchResultRequiresCurrentGrant(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	savedSourceRemote(ds, c)
	ctx, db := newSourceGrant(t, s, ListDataSourceBranchesOperation)
	want := []DataSourceBranch{{Name: "main", IsDefault: true}}
	var payload []byte
	revoke := false
	s.gitBranchLister = scopedBranchRead(func(ctx context.Context, r GitBranchRequest) ([]DataSourceBranch, error) {
		require.NoError(t, providercall.Check(ctx))
		require.NotNil(t, r.Delegated)
		require.Equal(t, slug.Slug("acme"), r.OrganizationSlug)
		require.Equal(t, ds.Slug, r.Delegated.Source)
		require.Equal(t, "datasources:21", r.Delegated.Authorization.TargetID)
		payload = r.Auth.CredentialsJSON
		require.Contains(t, string(payload), "synthetic")
		if revoke {
			db.scopes = nil
		}
		return want, nil
	})
	got, err := s.listDelegatedGitBranches(ctx, "acme", ds.Slug)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, make([]byte, len(payload)), payload)
	payload = nil
	revoke = true
	got, err = s.listDelegatedGitBranches(ctx, "acme", ds.Slug)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Nil(t, got)
	require.NotEmpty(t, payload)
	require.Equal(t, make([]byte, len(payload)), payload)
}

func TestDelegatedSourceAdoptionWithholdsCredentialsOnChange(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	savedSourceRemote(ds, c)
	ctx, db := newSourceGrant(t, s, AdoptPipelineBackendOperation)
	req := adoptionSourceRequest("https://git.example.test/team/flows.git")
	reject := func(want error) {
		t.Helper()
		_, auth, bound, err := s.PrepareDelegatedProjectSource(ctx, "acme", req)
		require.ErrorIs(t, err, want)
		require.Nil(t, bound)
		require.Empty(t, auth)
	}
	remote := ds.Config
	ds.Config = []byte("{")
	reject(authorization.ErrQueuedAuthorityLost)
	ds.Config = remote
	req.ExpectedProjectUpdatedAt = new(time.Time)
	db.permissions = []string{"projects:update", "datasources:read"}
	reject(authorization.ErrQueuedAuthorityLost)
	req.ExpectedProjectUpdatedAt = nil
	ds.Credential.Kind = "oauth2_grant"
	reject(connector.ErrConnectorUnavailable)
	ds.Credential.Kind = "static_secret"
	var payload []byte
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		payload = []byte("synthetic")
		ds.ConnectionTestRevision++
		return credentialssvc.RuntimeCredential{PlaintextJSON: payload, Version: p.ExpectedVersion}, nil
	}
	reject(authorization.ErrQueuedAuthorityLost)
	require.Equal(t, make([]byte, len("synthetic")), payload)
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{}, context.Canceled
	}
	reject(context.Canceled)
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = sourceUnavailableAfterAdmission(ds)
	reject(ErrDataSourceNotFound)
}

func sourceUnavailableAfterAdmission(ds *repods.DataSource) func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
	first := true
	return func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		if first {
			first = false
			return ds, nil
		}
		return nil, ErrDataSourceNotFound
	}
}

func TestDelegatedSourceBranchFailuresStopBeforeDispatch(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx, _ := newSourceGrant(t, s, ListDataSourceBranchesOperation)
	s.gitBranchLister = delegatedBranchAdmissionExecutor{}
	reject := func(want error) {
		t.Helper()
		got, err := s.listDelegatedGitBranches(ctx, "acme", ds.Slug)
		require.ErrorIs(t, err, want)
		require.Nil(t, got)
	}
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{}, context.Canceled
	}
	reject(context.Canceled)
	ds.Config = []byte(`{"repo_url":"https://gitlab.com/team/flows.git"}`)
	reject(ErrGitLabBranchRepositoryBinding)
	ds.Type = model.DataSourceTypeGit
	reject(connector.ErrConnectorUnavailable)
	ds.Credential.Kind = "static_secret"
	reject(context.Canceled)
	ds.Type = model.DataSourceTypePostgres
	reject(connector.ErrConnectorUnavailable)
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = sourceUnavailableAfterAdmission(ds)
	reject(ErrDataSourceNotFound)
}

type adoptionTokenIssuer struct{ scopedGitHubTokenManager }

func (m *adoptionTokenIssuer) TokenForBackendAdoption(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
	return m.issue(ctx, org, p)
}

func TestDelegatedSourceGitHubAdoptionPinsInstallationAndPrincipal(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ds.Type = model.DataSourceTypeGithub
	ds.Config = []byte(providerAccessGitHubConfig)
	ds.ReadOnly = false
	ds.Credential.Kind = "static_secret"
	ctx, db := newSourceGrant(t, s, AdoptPipelineBackendOperation)
	m := &adoptionTokenIssuer{}
	s.githubApps = m
	m.connection = &githubappsvc.Connection{InstallationID: 4, AccountID: 5, Repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "team/flows"}}}
	token := githubappsvc.InstallationToken{
		InstallationID: 4, AccountID: 5, AppID: 6, RepositoryID: 42, RepositoryName: "team/flows",
		Token: "synthetic", ContentsPermission: "read", ExpiresAt: time.Now().Add(time.Hour),
	}
	changeAccount := false
	m.issue = func(ctx context.Context, org slug.Slug, p githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
		require.Equal(t, slug.Slug("acme"), org)
		require.Equal(t, int64(42), p.RepositoryID)
		require.NoError(t, p.Authorize(ctx))
		if changeAccount {
			m.connection.AccountID++
		}
		return token, nil
	}
	req := adoptionSourceRequest("github.com/team/flows")
	_, auth, bound, err := s.PrepareDelegatedProjectSource(ctx, "acme", req)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Empty(t, auth)
	require.Nil(t, bound)
	token.PrincipalID = 8
	token.PrincipalLogin = "builder"
	changeAccount = true
	_, auth, bound, err = s.PrepareDelegatedProjectSource(ctx, "acme", req)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Empty(t, auth)
	require.Nil(t, bound)
	require.Equal(t, int64(6), m.connection.AccountID)
	changeAccount = false
	m.connection.AccountID = 5
	guarded, auth, bound, err := s.PrepareDelegatedProjectSource(ctx, "acme", req)
	require.NoError(t, err)
	require.NotNil(t, auth.GitHubProposalAuthority)
	require.NotNil(t, auth.GitHubFileRead)
	require.Equal(t, "8", auth.GitHubProposalAuthority.Authority.ExecutingPrincipalID)
	require.NoError(t, bound.VerifyTransaction(guarded, db))
	db.fail = "LockGitHubAppRepositoryBinding"
	require.ErrorIs(t, bound.VerifyTransaction(guarded, db), authorization.ErrQueuedAuthorityLost)
	db.fail = ""
	auth.GitHubFileRead.Token.ExpiresAt = time.Time{}
	require.ErrorIs(t, bound.VerifyTransaction(guarded, db), authorization.ErrQueuedAuthorityLost)
}

func TestDelegatedSourceGitLabAttachmentRechecksRepository(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx, db := newSourceGrant(t, s, AttachGitLabConnectionOperation)
	s.gitBranchLister = delegatedBranchAdmissionExecutor{}
	attach := func() error {
		return s.AttachOrganizationGitLabConnection(ctx, "acme", ds.Slug, model.SystemEventActor())
	}
	require.ErrorIs(t, attach(), credentialssvc.ErrCredentialNotFound)
	var conn credentialssvc.OrganizationGitLabConnection
	conn.Credential.Status = credentialssvc.CredentialStatusActive
	conn.Credential.Slug = "grant"
	conn.Credential.UpdatedAt = ds.Credential.UpdatedAt
	c.GetOrganizationGitLabConnectionFn = func(context.Context, slug.Slug) (credentialssvc.OrganizationGitLabConnection, error) {
		return conn, nil
	}
	repo := credentialssvc.ProviderRepository{ID: "42", FullName: "team/flows", WebURL: "https://gitlab.com/team/flows"}
	var beforeCheck func()
	c.resolveRepositoryFn = func(ctx context.Context, p credentialssvc.ResolveProviderRepositoryParams) (credentialssvc.ProviderRepository, error) {
		require.Equal(t, ds.Slug, p.AttachSource)
		require.Equal(t, "42", p.RepositoryID)
		require.Equal(t, credentialssvc.RuntimeCredentialVersion("grant", conn.Credential.UpdatedAt), p.ExpectedVersion)
		if beforeCheck != nil {
			beforeCheck()
		}
		return repo, providercall.Check(ctx)
	}
	attachments := 0
	c.AttachOrganizationGitLabConnectionFn = func(_ context.Context, p credentialssvc.AttachOrganizationGitLabConnectionParams) error {
		attachments++
		require.Equal(t, ds.Slug, p.DataSourceSlug)
		require.Equal(t, conn.Credential.Slug, p.ExpectedCredentialSlug)
		return nil
	}
	require.ErrorIs(t, attach(), authorization.ErrQueuedAuthorityLost)
	repo.CloneURL = repo.WebURL + ".git"
	beforeCheck = func() { db.sourceID = "datasources:22" }
	require.ErrorIs(t, attach(), authorization.ErrQueuedAuthorityLost)
	beforeCheck = func() { ds.ReadOnly = false }
	require.ErrorIs(t, attach(), authorization.ErrQueuedAuthorityLost)
	ds.ReadOnly = true
	beforeCheck = func() { db.scopes = nil }
	require.ErrorIs(t, attach(), authorization.ErrQueuedAuthorityLost)
	require.Zero(t, attachments)
	ctx, _ = newSourceGrant(t, s, AttachGitLabConnectionOperation)
	beforeCheck = nil
	require.ErrorIs(t, attach(), ErrConnectionTestConflict)
	require.Equal(t, 1, attachments)
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = sourceUnavailableAfterAdmission(ds)
	require.ErrorIs(t, attach(), ErrDataSourceNotFound)
	require.Equal(t, 1, attachments)
}

func TestDelegatedSourceProofStopsOnSourceChange(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx, _ := newSourceGrant(t, s, authorization.OperationEnableDataSourceProof, authorization.OperationSetupGitLabProofWebhook)
	s.gitLabWebhooks = boundProofWebhookManager{}
	ensure := func() error { return s.EnsureDelegatedProofWebhook(ctx, "acme", ds.Slug, "42") }
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = sourceUnavailableAfterAdmission(ds)
	require.ErrorIs(t, ensure(), ErrDataSourceNotFound)
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		current := *ds
		return &current, nil
	}
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		ds.IsActive = false
		return credentialssvc.RuntimeCredential{Version: p.ExpectedVersion, PlaintextJSON: []byte("synthetic")}, nil
	}
	require.ErrorIs(t, ensure(), authorization.ErrQueuedAuthorityLost)
	require.False(t, ds.IsActive)
}

func TestDelegatedSourceSelectionRequiresBothPermissions(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ctx, db := newSourceGrant(t, s, SelectProviderRepositoryOperation)
	org := slug.Slug("acme")
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: SelectProviderRepositoryOperation, OrgSlug: &org, Resource: model.ResourceDataSources, Action: model.Update,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: ds.Slug},
	}, authorization.DelegatedActor(ctx))
	grant, err := repositorySelectionBinding(ctx, db, input)
	require.NoError(t, err)
	guarded := s.guardRepositorySource(ctx, org, ds, input, grant)
	require.NoError(t, providercall.Check(guarded))
	for _, permission := range []string{"datasources:read", "datasources:update"} {
		db.permissions = []string{permission}
		require.ErrorIs(t, providercall.Check(guarded), authorization.ErrQueuedAuthorityLost)
	}
	db.permissions = []string{"datasources:read", "datasources:update"}
	canceled := providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	require.ErrorIs(t, providercall.Check(s.guardRepositorySource(canceled, org, ds, input, grant)), context.Canceled)
	s.repo.(*testutil.FakeDataSourceRepo).FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		return nil, ErrDataSourceNotFound
	}
	require.ErrorIs(t, providercall.Check(guarded), ErrDataSourceNotFound)
}

func TestDelegatedSourceBranchRenewalRequiresRevisionAdvance(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	ctx, _ := newSourceGrant(t, s, ListDataSourceBranchesOperation)
	s.gitBranchLister = delegatedBranchAdmissionExecutor{}
	renewed := ds.Credential.UpdatedAt.Add(time.Minute)
	version := credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, renewed)
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		require.NotEqual(t, version, p.ExpectedVersion)
		ds.Credential.UpdatedAt = renewed
		return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, Version: version, PlaintextJSON: []byte(`{"access_token":"synthetic"}`)}, nil
	}
	got, err := s.listDelegatedGitBranches(ctx, "acme", ds.Slug)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Nil(t, got)
	require.Equal(t, renewed, ds.Credential.UpdatedAt)
	c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{Version: p.ExpectedVersion, PlaintextJSON: []byte(`{"auth_type":"https","username":"other","token":"synthetic"}`)}, nil
	}
	got, err = s.listDelegatedGitBranches(ctx, "acme", ds.Slug)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Nil(t, got)
}
