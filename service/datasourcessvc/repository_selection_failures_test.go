package datasourcessvc

import (
	"context"
	"testing"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/stretchr/testify/require"
)

func TestRepositorySelectionAdmission(t *testing.T) {
	s, ds, _ := newProviderAccessFixture(t)
	ctx := delegatedProviderAccessContext(t)
	reject := func(id string, want error) {
		t.Helper()
		before := string(ds.Config)
		got, err := s.SelectProviderRepository(ctx, "acme", ds.Slug, model.SystemEventActor(), SelectProviderRepositoryParams{RepositoryID: id})
		require.Nil(t, got)
		require.ErrorIs(t, err, want)
		require.Equal(t, before, string(ds.Config))
	}
	reject("", ErrInvalidInput)
	reject("42", connector.ErrConnectorUnavailable)
	s.gitBranchLister = delegatedBranchAdmissionExecutor{}
	ds.Credential.Status = "pending"
	reject("42", authorization.ErrQueuedAuthorityLost)
	ds.Credential.Status = "active"
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s.connectorRegistry = disabled
	reject("42", connector.ErrConnectorUnavailable)
	s.connectorRegistry = nil
	reject("42", authorization.ErrQueuedDelegationDenied)
	ds.Type = model.DataSourceTypeGithub
	_, err = s.ListProviderRepositories(ctx, "acme", ds.Slug)
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	_, err = s.ListProviderRepositories(t.Context(), "acme", ds.Slug)
	require.ErrorIs(t, err, xerror.Unavailable(xerror.DataSource))
	ds.Type = model.DataSourceTypeGit
	reject("42", ErrInvalidDataSourceType)
	_, err = s.ListProviderRepositories(ctx, "acme", ds.Slug)
	require.ErrorIs(t, err, ErrInvalidDataSourceType)
}

func TestRepositorySelectionRetainsSourceOnFailure(t *testing.T) {
	for _, stage := range []string{"lookup", "list", "bad config", "incomplete binding", "lock", "locked lookup", "reload"} {
		t.Run(stage, func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeGitlab
			f.saved.Config = []byte(`{"base_path":"reports"}`)
			if stage == "bad config" {
				f.saved.Config = []byte("{")
			}
			old := string(f.saved.Config)
			failure := credentialssvc.ErrCredentialAuditUnavailable
			find := f.repo.FindBySlugFn
			locked := false
			f.repo.FindBySlugFn = func(ctx context.Context, tx postgres.DBTX, org, source slug.Slug) (*repods.DataSource, error) {
				if stage == "lookup" || stage == "locked lookup" && locked || stage == "reload" && f.probes > 0 {
					return nil, failure
				}
				return find(ctx, tx, org, source)
			}
			if stage == "lookup" || stage == "list" {
				f.creds.listRepositoriesFn = func(_ context.Context, p credentialssvc.ListProviderRepositoriesParams) ([]credentialssvc.ProviderRepository, error) {
					require.Equal(t, "list", stage)
					require.Equal(t, dataSourceCredentialOwner("acme", f.saved.Slug), p.Owner)
					return nil, failure
				}
				repos, err := f.svc.ListProviderRepositories(t.Context(), "acme", f.saved.Slug)
				require.Nil(t, repos)
				require.ErrorIs(t, err, failure)
				if stage == "list" {
					return
				}
			}
			f.creds.resolveRepositoryFn = func(context.Context, credentialssvc.ResolveProviderRepositoryParams) (credentialssvc.ProviderRepository, error) {
				if stage == "incomplete binding" {
					return credentialssvc.ProviderRepository{}, nil
				}
				return selectedGitLabBinding(), nil
			}
			f.repo.LockDataSourceForUpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				if stage == "lock" {
					return failure
				}
				locked = true
				return nil
			}
			f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
				require.Equal(t, "reload", stage)
				require.True(t, locked)
				f.saved.Config = p.ConfigJSON
				return &f.saved, nil
			}
			got, err := f.svc.SelectProviderRepository(t.Context(), "acme", f.saved.Slug, model.SystemEventActor(), SelectProviderRepositoryParams{RepositoryID: "42"})
			require.Nil(t, got)
			if stage == "bad config" || stage == "incomplete binding" {
				require.ErrorIs(t, err, ErrInvalidInput)
			} else {
				require.ErrorIs(t, err, failure)
			}
			if stage == "reload" {
				require.Contains(t, string(f.saved.Config), "team/flows")
				require.Len(t, f.events.calls, 1)
				require.Equal(t, model.EventActionUpdate, f.events.calls[0].Action)
				require.Equal(t, 1, f.probes)
			} else {
				require.Equal(t, old, string(f.saved.Config))
				require.Empty(t, f.events.calls)
				require.Zero(t, f.probes)
			}
		})
	}
}

func selectedGitLabBinding() credentialssvc.ProviderRepository {
	return credentialssvc.ProviderRepository{ID: "42", Name: "flows", FullName: "team/flows", WebURL: "https://gitlab.com/team/flows", CloneURL: "https://gitlab.com/team/flows.git", DefaultBranch: "main"}
}

func TestProviderCredentialCallbackStopsOnLifecycleFailure(t *testing.T) {
	for _, stage := range []string{"lookup", "audit", "credential"} {
		t.Run(stage, func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeHTTP
			f.saved.Config = []byte(`{"base_url":"https://api.example"}`)
			failure := credentialssvc.ErrCredentialAuditUnavailable
			f.creds.completeOAuthCallbackFn = func(context.Context, credentialssvc.CompleteOAuthCallbackParams) (credentialssvc.CompleteOAuthCallbackResult, error) {
				return credentialssvc.CompleteOAuthCallbackResult{Owner: dataSourceCredentialOwner("acme", f.saved.Slug), Intent: credentialssvc.OAuthInstallIntentRotate}, nil
			}
			if stage == "lookup" {
				f.repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
					return nil, failure
				}
				require.ErrorIs(t, f.svc.RecordCredentialLifecycleEvent(t.Context(), "acme", f.saved.Slug, model.SystemEventActor(), model.EventActionRevoke), failure)
			}
			if stage == "audit" {
				f.events.err = failure
			}
			f.creds.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				require.Equal(t, "credential", stage)
				return credentialssvc.RuntimeCredential{}, failure
			}
			result, err := f.svc.CompleteProviderOAuthCallback(t.Context(), credentialssvc.CompleteOAuthCallbackParams{Provider: "http"})
			require.Empty(t, result)
			require.ErrorIs(t, err, failure)
			require.Zero(t, f.factories)
			if stage == "credential" {
				require.Len(t, f.events.calls, 1)
				require.Equal(t, model.EventActionRotate, f.events.calls[0].Action)
				require.Equal(t, model.EventActorTypeExternal, f.events.calls[0].ActorType)
			}
		})
	}
}

func TestProviderCredentialHTTPGrantDisabled(t *testing.T) {
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s := service{connectorRegistry: disabled}
	credentials := httpOAuthCredentials()
	credentials["oauth"].(map[string]any)["grant_type"] = "authorization_code"
	app, err := s.httpOAuthApp(model.DataSourceTypeHTTP, []byte(`{"base_url":"https://api.example"}`), credentials)
	require.Nil(t, app)
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
}

func TestProviderCredentialInstallRejectsInvalidConsent(t *testing.T) {
	writable := false
	for _, tc := range []struct {
		name   string
		params StartProviderDataSourceInstallParams
	}{
		{"missing name", StartProviderDataSourceInstallParams{Type: model.DataSourceTypeHubSpot, ConfigJSON: []byte("{}")}},
		{"invalid slug", StartProviderDataSourceInstallParams{Name: "CRM", Slug: "bad slug", Type: model.DataSourceTypeHubSpot, ConfigJSON: []byte("{}")}},
		{"workspace unknown setting", StartProviderDataSourceInstallParams{Name: "Drive", Type: model.DataSourceTypeGoogleWorkspace, ConfigJSON: []byte(`{"unexpected":true}`)}},
		{"stripe writable", StartProviderDataSourceInstallParams{Name: "Billing", Type: model.DataSourceTypeStripe, ConfigJSON: []byte("{}"), ReadOnly: &writable}},
		{"stripe malformed", StartProviderDataSourceInstallParams{Name: "Billing", Type: model.DataSourceTypeStripe, ConfigJSON: []byte("{")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			got, err := f.svc.StartProviderDataSourceInstall(t.Context(), "acme", model.UserEventActor("alice"), tc.params.Type.String(), &tc.params)
			require.Nil(t, got)
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, f.events.calls)
			require.Empty(t, f.creds.credentials)
		})
	}
}

type providerMethodReader struct {
	Service
	source *DataSource
	err    error
}

func (r providerMethodReader) FindBySlug(context.Context, slug.Slug, slug.Slug) (*DataSource, error) {
	return r.source, r.err
}

func TestProviderCredentialStoredMethodFallback(t *testing.T) {
	source := &DataSource{Type: model.DataSourceTypeHubSpot}
	reader := providerMethodReader{source: source}
	lookup := func(wantKind model.DataSourceType, wantMethod string, wantErr error) {
		t.Helper()
		kind, method, err := LookupStoredConnectorMethod(t.Context(), reader, "acme", "crm")
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, wantKind, kind)
		require.Equal(t, wantMethod, method)
	}
	lookup(model.DataSourceTypeHubSpot, connector.MethodToken, nil)
	source.Credential = &credentialssvc.CredentialMetadata{}
	source.Credential.OAuth.Provider = "hubspot"
	lookup(model.DataSourceTypeHubSpot, connector.MethodOAuth, nil)
	reader.source = nil
	lookup(model.DataSourceTypeUnknown, "", ErrDataSourceNotFound)
	reader.err = context.Canceled
	lookup(model.DataSourceTypeUnknown, "", context.Canceled)
}

func TestProviderCredentialDraftRejectedBeforeProbe(t *testing.T) {
	f := newSourceCredentialFixture(t)
	f.creds.AcquireHTTPOAuthTestCredentialFn = func(context.Context, credentialssvc.HTTPOAuthApp) (credentialssvc.RuntimeCredential, error) {
		return credentialssvc.RuntimeCredential{}, credentialssvc.ErrCredentialAuditUnavailable
	}
	reject := func(p TestConnectionParams, want error) {
		t.Helper()
		err := f.svc.TestConnection(t.Context(), "acme", &p)
		require.ErrorIs(t, err, want)
		require.Zero(t, f.factories)
		require.Empty(t, f.events.calls)
	}
	reject(TestConnectionParams{Type: model.DataSourceTypeGoogleWorkspace}, ErrInvalidInput)
	reject(TestConnectionParams{Type: model.DataSourceTypeGithub, ConfigJSON: []byte("{}")}, ErrInvalidInput)
	p := TestConnectionParams{Type: model.DataSourceTypeHTTP, ConfigJSON: []byte(`{"base_url":"https://api.example"}`), Credentials: httpOAuthCredentials()}
	reject(p, credentialssvc.ErrCredentialAuditUnavailable)
	p.Credentials["bearer_token"] = "synthetic"
	reject(p, ErrInvalidInput)
}

func TestProviderCredentialValidationRequiresAudit(t *testing.T) {
	f := newSourceCredentialFixture(t)
	f.events.err = credentialssvc.ErrCredentialAuditUnavailable
	got, err := f.svc.ValidateCredentialLifecycle(t.Context(), "acme", f.saved.Slug, model.UserEventActor("alice"), model.EventActionRotate)
	require.Nil(t, got)
	require.ErrorIs(t, err, credentialssvc.ErrCredentialAuditUnavailable)
	require.Equal(t, 1, f.probes)
	require.Len(t, f.events.calls, 1)
	require.Equal(t, model.EventActionRotate, f.events.calls[0].Action)
}
