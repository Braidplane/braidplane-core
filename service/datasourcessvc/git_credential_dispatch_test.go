package datasourcessvc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/stretchr/testify/require"
)

func TestGitCredentialDispatchProofWebhook(t *testing.T) {
	for _, stage := range []string{"unmanaged", "repository", "refresh", "malformed grant", "empty grant", "malformed static", "ordinary static", "oauth user", "grant"} {
		t.Run(stage, func(t *testing.T) {
			s, ds, c := newProviderAccessFixture(t)
			manager := &recordingGitLabWebhookManager{}
			s.gitLabWebhooks = manager
			old := string(ds.Config)
			failure := credentialssvc.ErrCredentialAuditUnavailable
			var want error
			if stage == "unmanaged" {
				ds.Type = model.DataSourceTypeGithub
				want = ErrInvalidInput
			}
			if stage == "repository" || stage == "refresh" {
				want = failure
			}
			if strings.HasPrefix(stage, "malformed") || stage == "empty grant" {
				want = xerror.InvalidCredentials()
			}
			c.resolveRepositoryFn = func(_ context.Context, p credentialssvc.ResolveProviderRepositoryParams) (credentialssvc.ProviderRepository, error) {
				require.Equal(t, "42", p.RepositoryID)
				if stage == "repository" {
					return credentialssvc.ProviderRepository{}, failure
				}
				return selectedGitLabBinding(), nil
			}
			reads := 0
			c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				reads++
				require.Equal(t, dataSourceCredentialOwner("acme", ds.Slug), p.Owner)
				grant := credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, PlaintextJSON: []byte(`{"access_token":"initial"}`)}
				if reads == 1 {
					return grant, nil
				}
				switch stage {
				case "refresh":
					return credentialssvc.RuntimeCredential{}, failure
				case "malformed grant":
					grant.PlaintextJSON = []byte("{")
				case "empty grant":
					grant.PlaintextJSON = []byte(`{"access_token":" "}`)
				case "malformed static":
					return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindStaticSecret, PlaintextJSON: []byte("{")}, nil
				case "ordinary static":
					return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindStaticSecret, PlaintextJSON: []byte(`{"username":"user","token":"fresh"}`)}, nil
				case "oauth user":
					return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindStaticSecret, PlaintextJSON: []byte(`{"username":"oauth2","token":"fresh"}`)}, nil
				case "grant":
					grant.PlaintextJSON = []byte(`{"access_token":"fresh"}`)
				}
				return grant, nil
			}
			err := s.EnsureProofWebhook(t.Context(), "acme", ds.Slug)
			require.ErrorIs(t, err, want)
			require.Equal(t, old, string(ds.Config))
			if stage == "oauth user" || stage == "grant" {
				require.Equal(t, 1, manager.calls)
				require.Contains(t, string(manager.credentialsJSON), "fresh")
			} else {
				require.Zero(t, manager.calls)
			}
		})
	}
}

func TestGitCredentialDispatchRejectsStaleGrantOrRepository(t *testing.T) {
	for _, stage := range []string{"renewal", "gitlab moved", "github moved", "malformed", "empty"} {
		t.Run(stage, func(t *testing.T) {
			s, ds, c := newProviderAccessFixture(t)
			if stage == "github moved" {
				ds.Type = model.DataSourceTypeGithub
				ds.Config = []byte(providerAccessGitHubConfig)
				s.githubApps = &fakeGitHubAppManager{connection: &githubappsvc.Connection{Repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "other/flows"}}}}
			}
			old := string(ds.Config)
			raw := []byte(`{"token":"synthetic"}`)
			kind := credentialssvc.CredentialKindStaticSecret
			want := authorization.ErrQueuedAuthorityLost
			if stage == "malformed" {
				kind = credentialssvc.CredentialKindOAuth2Grant
				raw = []byte("{")
				want = xerror.Unexpected()
			}
			if stage == "empty" {
				kind = credentialssvc.CredentialKindOAuth2Grant
				raw = []byte(`{"access_token":" "}`)
				want = xerror.InvalidCredentials()
			}
			c.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				require.Equal(t, "original", p.ExpectedVersion)
				return credentialssvc.RuntimeCredential{Kind: kind, Version: "renewed", PlaintextJSON: raw}, nil
			}
			c.resolveRepositoryWithTokenFn = func(_ context.Context, p credentialssvc.ResolveProviderRepositoryWithTokenParams) (credentialssvc.ProviderRepository, error) {
				require.Equal(t, "gitlab moved", stage)
				require.Equal(t, "synthetic", p.AccessToken)
				binding := selectedGitLabBinding()
				binding.CloneURL = "https://gitlab.com/other/flows.git"
				return binding, nil
			}
			ctx := WithGitExecutionCredentialCheck(t.Context(), "original", func(_ context.Context, v string) error {
				require.Equal(t, "renewed", v)
				if stage == "renewal" {
					return authorization.ErrQueuedAuthorityLost
				}
				return nil
			})
			auth, err := s.ResolveGitExecutionAuth(ctx, "acme", ds.Slug)
			require.Nil(t, auth)
			require.ErrorIs(t, err, want)
			require.Equal(t, make([]byte, len(raw)), raw)
			require.Equal(t, old, string(ds.Config))
		})
	}
}

type repositoryTokenRecorder struct {
	*fakeGitHubAppManager
	calls int
}

func (r *repositoryTokenRecorder) Token(ctx context.Context, org slug.Slug, ids []int64) (githubappsvc.InstallationToken, error) {
	r.calls++
	return r.fakeGitHubAppManager.Token(ctx, org, ids)
}

func TestGitCredentialDispatchUnavailableRepository(t *testing.T) {
	for _, stage := range []string{"binding", "token"} {
		t.Run(stage, func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeGithub
			f.saved.Config = []byte(providerAccessGitHubConfig)
			f.creds.credentials[f.saved.Slug] = []byte("{}")
			failure := xerror.Unavailable(xerror.DataSource)
			app := &fakeGitHubAppManager{tokenErr: failure, connection: &githubappsvc.Connection{Repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "team/flows"}}}}
			if stage == "binding" {
				app.getErr = failure
			}
			tokens := &repositoryTokenRecorder{fakeGitHubAppManager: app}
			f.svc.githubApps = tokens
			marked := false
			f.repo.MarkTestFailureFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, rev int64, msg string, _ json.RawMessage) (*repods.DataSource, error) {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, f.saved.Slug, source)
				require.Equal(t, f.saved.ConnectionTestRevision, rev)
				require.Contains(t, msg, "no longer accessible")
				marked = true
				return nil, ErrConnectionTestConflict
			}
			auth, err := f.svc.ResolveGitAuth(t.Context(), "acme", f.saved.Slug)
			require.Nil(t, auth)
			require.True(t, marked)
			if stage == "binding" {
				require.Zero(t, tokens.calls)
			} else {
				require.Equal(t, 1, tokens.calls)
			}
			require.ErrorIs(t, err, failure)
			require.ErrorIs(t, err, ErrConnectionTestConflict)
		})
	}
}

func TestGitCredentialDispatchRemotePreparation(t *testing.T) {
	for _, provider := range []model.DataSourceType{model.DataSourceTypeGithub, model.DataSourceTypeGitlab} {
		t.Run(provider.String(), func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			f.saved.Type = provider
			f.saved.Config = []byte(`{"repo_url":"https://example.invalid/team/flows"}`)
			f.creds.credentials[f.saved.Slug] = []byte(`{"auth_type":"https","token":"synthetic"}`)
			f.svc.prepareGitRemote = func(_ context.Context, url string, env []string, _ hostguard.DestinationPolicy) (string, []string, error) {
				require.Equal(t, "https://example.invalid/team/flows", url)
				username := "oauth2"
				if provider == model.DataSourceTypeGithub {
					username = "x-access-token"
				}
				require.Contains(t, strings.Join(env, "\n"), username)
				return "", nil, context.Canceled
			}
			auth, err := f.svc.ResolveGitAuth(t.Context(), "acme", f.saved.Slug)
			require.Nil(t, auth)
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestGitCredentialDispatchBranchInput(t *testing.T) {
	for _, tc := range []struct {
		name, config, credentials string
		want                      error
	}{
		{"malformed config", "{", "{}", xerror.Unexpected()},
		{"malformed credentials", "{}", "{", xerror.Unexpected()},
		{"missing key", `{"repo_url":"https://example.invalid"}`, `{"auth_type":"ssh"}`, xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := GitBranchRequest{Auth: GitExecutionAuth{DataSourceType: model.DataSourceTypeGitlab, ConfigJSON: []byte(tc.config), CredentialsJSON: []byte(tc.credentials)}, MaxResultBytes: 128, MaxResultItems: 1}
			branches, err := (localGitBranchExecutor{}).ListGitBranches(t.Context(), req)
			require.Nil(t, branches)
			require.ErrorIs(t, err, tc.want)
		})
	}
	_, err := ExecuteGitBranchList(t.Context(), nil, GitBranchRequest{})
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
}

func TestGitCredentialDispatchDelegatedProbe(t *testing.T) {
	for _, stage := range []string{"unbound", "denied", "disabled", "factory", "probe", "success"} {
		t.Run(stage, func(t *testing.T) {
			req := GitBranchRequest{
				Auth:           GitExecutionAuth{DataSourceType: model.DataSourceTypeGit, CredentialsJSON: []byte(`{"auth_type":"https","username":"reader","token":"synthetic"}`)},
				MaxResultBytes: 512, MaxResultItems: 2,
				Delegated: &DelegatedGitBranchBinding{Operation: SelectProviderRepositoryOperation, Config: []byte(`{"repo_url":"https://example.invalid/team/flows.git"}`)},
			}
			ctx := t.Context()
			if stage != "unbound" {
				ctx = providercall.WithCheck(ctx, func(context.Context) error {
					if stage == "denied" {
						return authorization.ErrQueuedDelegationDenied
					}
					return nil
				})
			}
			probed, closed := false, false
			var factory connector.NewConnectorFunc = func(_ context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
				require.Equal(t, req.Auth.DataSourceType, kind)
				require.JSONEq(t, string(req.Delegated.Config), string(config))
				require.JSONEq(t, string(req.Auth.CredentialsJSON), string(credentials))
				if stage == "factory" {
					return nil, context.Canceled
				}
				c := testutil.NewFakeSQLConnector()
				c.TestConnectionFn = func(context.Context) error {
					probed = true
					if stage == "probe" {
						return context.Canceled
					}
					return nil
				}
				c.CloseFn = func() error { closed = true; return nil }
				return c, nil
			}
			if stage == "disabled" {
				factory = nil
			}
			branches, err := ExecuteGitBranchList(ctx, factory, req)
			require.Nil(t, branches)
			require.Equal(t, stage == "success" || stage == "probe", probed)
			require.Equal(t, probed, closed)
			switch stage {
			case "unbound":
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			case "denied":
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
			case "disabled":
				require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
			case "factory", "probe":
				require.ErrorIs(t, err, ErrConnectionFailed)
			case "success":
				require.NoError(t, err)
			}
		})
	}
}

func TestGitCredentialDispatchLookupFailure(t *testing.T) {
	f := newSourceCredentialFixture(t)
	f.repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
		return nil, repods.ErrDataSourceNotFound
	}
	auth, err := f.svc.ResolveGitAuth(t.Context(), "acme", f.saved.Slug)
	require.Nil(t, auth)
	require.ErrorIs(t, err, repods.ErrDataSourceNotFound)
	branches, err := f.svc.ListBranches(t.Context(), "acme", f.saved.Slug)
	require.Nil(t, branches)
	require.ErrorIs(t, err, repods.ErrDataSourceNotFound)
	_, method, err := f.svc.StoredConnectorMethod(t.Context(), "acme", f.saved.Slug)
	require.Empty(t, method)
	require.ErrorIs(t, err, repods.ErrDataSourceNotFound)
	require.ErrorIs(t, f.svc.EnsureProofWebhook(t.Context(), "acme", f.saved.Slug), repods.ErrDataSourceNotFound)
}

func TestGitCredentialDispatchMalformedRemote(t *testing.T) {
	for _, kind := range []model.DataSourceType{model.DataSourceTypeGithub, model.DataSourceTypeGitlab} {
		t.Run(kind.String(), func(t *testing.T) {
			f := newSourceCredentialFixture(t)
			f.saved.Type = kind
			f.saved.Config = []byte(`{"repo_url":"https://%zz"}`)
			f.creds.credentials[f.saved.Slug] = []byte(`{"auth_type":"https","token":"synthetic"}`)
			direct, err := f.svc.ResolveGitAuth(t.Context(), "acme", f.saved.Slug)
			require.Nil(t, direct)
			require.ErrorIs(t, err, xerror.ValidationFailed())
			request, err := f.svc.ResolveGitExecutionAuth(t.Context(), "acme", f.saved.Slug)
			require.NoError(t, err)
			isolated, err := PrepareGitExecutionAuth(t.Context(), *request)
			require.Nil(t, isolated)
			require.ErrorIs(t, err, xerror.ValidationFailed())
		})
	}
}

func TestGitCredentialDispatchTransportMismatch(t *testing.T) {
	f := newSourceCredentialFixture(t)
	f.saved.Type = model.DataSourceTypeGit
	f.saved.Config = []byte(`{"repo_url":"https://example.invalid/team/flows.git"}`)
	f.creds.credentials[f.saved.Slug] = []byte(`{"auth_type":"ssh"}`)
	direct, err := f.svc.ResolveGitAuth(t.Context(), "acme", f.saved.Slug)
	require.Nil(t, direct)
	require.ErrorIs(t, err, xerror.ValidationFailed())
	request, err := f.svc.ResolveGitExecutionAuth(t.Context(), "acme", f.saved.Slug)
	require.NoError(t, err)
	isolated, err := PrepareGitExecutionAuth(t.Context(), *request)
	require.Nil(t, isolated)
	require.ErrorIs(t, err, xerror.ValidationFailed())
}

func TestGitCredentialDispatchDisabledConnector(t *testing.T) {
	s, ds, c := newProviderAccessFixture(t)
	disabled, err := connector.NewRegistry([]string{}, nil)
	require.NoError(t, err)
	s.connectorRegistry = disabled
	c.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
		t.Fatal("disabled GitLab source attempted to resolve credentials")
		return credentialssvc.RuntimeCredential{}, context.Canceled
	}
	auth, err := s.ResolveGitExecutionAuth(t.Context(), "acme", ds.Slug)
	require.Nil(t, auth)
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
}
