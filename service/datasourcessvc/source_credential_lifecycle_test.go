package datasourcessvc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type sourceCredentialFixture struct {
	svc       *service
	repo      *testutil.FakeDataSourceRepo
	creds     *fakeCredentialService
	events    *fakeDataSourceEventRecorder
	saved     repods.DataSource
	factories int
	probes    int
	probeErr  error
}

func newSourceCredentialFixture(t *testing.T) *sourceCredentialFixture {
	t.Helper()
	f := &sourceCredentialFixture{
		repo: testutil.NewFakeDataSourceRepo(), events: &fakeDataSourceEventRecorder{},
		saved: repods.DataSource{Slug: "prod-db", Name: "Production", Type: model.DataSourceTypePostgres, Config: []byte(`{"host":"db.example.com","port":5432,"database":"app"}`), IsActive: true, ConnectionTestRevision: 7},
	}
	f.repo.FindBySlugFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug) (*repods.DataSource, error) {
		require.Equal(t, slug.Slug("acme"), org)
		require.Equal(t, f.saved.Slug, source)
		copyDS := f.saved
		return &copyDS, nil
	}
	f.svc = newTestServiceWithEvents(t, f.repo, testutil.NewFakeSchemaMetadataRepo(), nil, func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		f.factories++
		c := testutil.NewFakeSQLConnector()
		c.TestConnectionFn = func(context.Context) error {
			f.probes++
			return f.probeErr
		}
		return c, nil
	}, f.events).(*service)
	f.creds = f.svc.credentials.(*fakeCredentialService)
	return f
}

func TestSourceLifecyclePostSaveProbeFailures(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"create", "update", "rotate", "validate", "callback"} {
		for _, conflict := range []bool{false, true} {
			name := operation + "/rejected"
			if conflict {
				name = operation + "/stale"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				f := newSourceCredentialFixture(t)
				actor := model.UserEventActor("alice")
				credentials := map[string]any{"username": "app", "password": "synthetic-private"}
				f.repo.CreateFn = func(_ context.Context, _ postgres.DBTX, org slug.Slug, p *repods.CreateParams) (*repods.DataSource, error) {
					require.Equal(t, slug.Slug("acme"), org)
					require.Equal(t, slug.Slug("credential-prod-db"), p.CredentialSlug)
					return &f.saved, nil
				}
				f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
					f.saved.Name = p.Name
					return &f.saved, nil
				}
				f.repo.UpdateCredentialsFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateCredentialsParams) (*repods.DataSource, error) {
					require.Equal(t, slug.Slug("credential-prod-db"), p.CredentialSlug)
					return &f.saved, nil
				}
				f.creds.completeOAuthCallbackFn = func(context.Context, credentialssvc.CompleteOAuthCallbackParams) (credentialssvc.CompleteOAuthCallbackResult, error) {
					return credentialssvc.CompleteOAuthCallbackResult{Owner: dataSourceCredentialOwner("acme", "prod-db"), Intent: credentialssvc.OAuthInstallIntentRotate, Actor: actor}, nil
				}
				if operation == "callback" {
					f.saved.Type = model.DataSourceTypeHTTP
					f.saved.Config = []byte(`{"base_url":"https://api.example"}`)
					f.creds.credentials["prod-db"] = []byte(`{"bearer_token":"synthetic-private"}`)
				}
				f.probeErr = ErrConnectionFailed.Detail("synthetic-private").WithPublicDetail("endpoint unavailable")
				recorded := false
				f.repo.MarkTestFailureFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, rev int64, msg string, _ json.RawMessage) (*repods.DataSource, error) {
					require.Equal(t, slug.Slug("acme"), org)
					require.Equal(t, f.saved.Slug, source)
					require.Equal(t, int64(7), rev)
					require.Equal(t, "endpoint unavailable", msg)
					if conflict {
						return nil, ErrConnectionTestConflict
					}
					recorded = true
					f.saved.IsActive = false
					return &f.saved, nil
				}
				var got *DataSource
				var err error
				switch operation {
				case "create":
					got, err = f.svc.Create(t.Context(), "acme", actor, &CreateParams{Name: f.saved.Name, Slug: f.saved.Slug, Type: f.saved.Type, ConfigJSON: f.saved.Config, Credentials: credentials})
				case "update":
					got, err = f.svc.Update(t.Context(), "acme", "prod-db", actor, &UpdateParams{Name: "Renamed"})
					require.Equal(t, "Renamed", f.saved.Name)
				case "rotate":
					got, err = f.svc.UpdateCredentials(t.Context(), "acme", "prod-db", actor, &UpdateCredentialsParams{Credentials: credentials})
					require.Contains(t, string(f.creds.credentials["prod-db"]), "synthetic-private")
				case "validate":
					got, err = f.svc.ValidateCredentialLifecycle(t.Context(), "acme", "prod-db", actor, model.EventActionRotate)
				case "callback":
					var result credentialssvc.CompleteOAuthCallbackResult
					result, err = f.svc.CompleteProviderOAuthCallback(t.Context(), credentialssvc.CompleteOAuthCallbackParams{Provider: "http"})
					require.Empty(t, result)
				}
				require.Nil(t, got)
				require.Equal(t, 1, f.probes)
				require.Equal(t, !conflict, recorded)
				if conflict {
					require.ErrorIs(t, err, ErrConnectionTestConflict)
				} else {
					require.ErrorIs(t, err, ErrInvalidInput)
				}
				require.NotContains(t, xerror.PublicDetail(err), "synthetic-private")
				if operation == "validate" {
					require.Empty(t, f.events.calls)
				} else {
					require.Len(t, f.events.calls, 1)
					raw, marshalErr := json.Marshal(f.events.calls)
					require.NoError(t, marshalErr)
					require.NotContains(t, string(raw), "synthetic-private")
				}
			})
		}
	}
}

func TestSourceLifecycleWorkspaceInventoryResetFailure(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"delete", "restore"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeGoogleWorkspace
			schema := testutil.NewFakeSchemaMetadataRepo()
			f.svc.schemaRepo = schema
			failure := xerror.New(xerror.KindInternal, "TEST_LIFECYCLE_FAILURE", "import reset failed")
			var steps []string
			schema.ResetImportBySlugFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug) (*repods.SchemaImportState, error) {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, f.saved.Slug, source)
				steps = append(steps, "invalidate")
				return nil, failure
			}
			f.repo.DeleteFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				steps = append(steps, "delete")
				return nil
			}
			f.repo.RestoreFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				steps = append(steps, "restore")
				return nil
			}
			if op == "delete" {
				require.ErrorIs(t, f.svc.Delete(t.Context(), "acme", "prod-db", model.SystemEventActor()), failure)
				require.Equal(t, []string{"invalidate"}, steps)
			} else {
				require.ErrorIs(t, f.svc.Restore(t.Context(), "acme", "prod-db", model.SystemEventActor()), failure)
				require.Equal(t, []string{"restore", "invalidate"}, steps)
			}
			require.Empty(t, f.events.calls)
		})
	}
}

func TestSourceLifecycleRejectsInvalidEdits(t *testing.T) {
	t.Parallel()
	for name, p := range map[string]*UpdateParams{
		"nil": nil, "empty": {}, "long name": {Name: strings.Repeat("x", 101)},
		"mixed review":              {Name: "rename", WriteModeReviewDigest: "digest"},
		"mixed activation":          {Name: "rename", SnowflakeActivationReviewDigest: "digest"},
		"registered mismatch":       {ConfigJSON: []byte(`{}`), ConfigFromCustomer: true, RegisteredConfig: true},
		"malformed customer config": {ConfigJSON: []byte("{"), ConfigFromCustomer: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			got, err := f.svc.Update(t.Context(), "acme", "prod-db", model.SystemEventActor(), p)
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Nil(t, got)
			require.Empty(t, f.events.calls)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleHTTPGrantReplacement(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"pending", "attach", "disable", "configure", "audit", "success"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeHTTP
			f.saved.Config = []byte(`{"base_url":"https://api.example/v1"}`)
			f.saved.ReadOnly = true
			actor := model.UserEventActor("alice")
			owner := credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "prod-db"}
			failure := xerror.New(xerror.KindInternal, "TEST_LIFECYCLE_FAILURE", "replacement unavailable")
			var steps []string
			step := func(name string) error {
				steps = append(steps, name)
				if stage == name {
					return failure
				}
				return nil
			}
			f.creds.createPendingOAuthFn = func(_ context.Context, p credentialssvc.CreatePendingOAuthCredentialParams) (credentialssvc.CredentialMetadata, error) {
				require.True(t, p.Replace)
				require.Equal(t, owner, p.Owner)
				require.Equal(t, actor, p.Actor)
				require.Equal(t, "http", p.Provider)
				return credentialssvc.CredentialMetadata{Slug: "pending-app"}, step("pending")
			}
			f.repo.UpdateCredentialsFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, p *repods.UpdateCredentialsParams) (*repods.DataSource, error) {
				require.Equal(t, owner.OrgSlug, org)
				require.Equal(t, owner.DataSourceSlug, source)
				require.Equal(t, slug.Slug("pending-app"), p.CredentialSlug)
				f.saved.Credential = &repods.CredentialMetadata{Slug: p.CredentialSlug, Kind: "oauth2_grant", Status: "pending", Provider: "http"}
				return &f.saved, step("attach")
			}
			f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
				require.Equal(t, owner.OrgSlug, org)
				require.Equal(t, owner.DataSourceSlug, source)
				require.Equal(t, f.saved.Name, p.Name)
				require.JSONEq(t, string(f.saved.Config), string(p.ConfigJSON))
				require.True(t, p.ReadOnly)
				require.NotNil(t, p.IsActive)
				require.False(t, *p.IsActive)
				f.saved.IsActive = false
				return &f.saved, step("disable")
			}
			f.creds.ConfigureHTTPOAuthAppFn = func(_ context.Context, p credentialssvc.ConfigureHTTPOAuthAppParams) error {
				require.Equal(t, owner, p.Owner)
				require.Equal(t, "https://api.example/v1", p.App.Destination)
				return step("configure")
			}
			if stage == "audit" {
				f.events.err = failure
			}
			got, err := f.svc.UpdateCredentials(t.Context(), "acme", "prod-db", actor, &UpdateCredentialsParams{Credentials: httpOAuthCredentials()})
			if stage == "success" {
				require.NoError(t, err)
				require.False(t, got.IsActive)
				require.Equal(t, credentialssvc.CredentialStatusPending, got.Credential.Status)
			} else {
				require.ErrorIs(t, err, failure)
				require.Nil(t, got)
			}
			var want []string
			for _, s := range []string{"pending", "attach", "disable", "configure"} {
				want = append(want, s)
				if stage == s {
					break
				}
			}
			require.Equal(t, want, steps)
			if stage == "audit" || stage == "success" {
				require.Len(t, f.events.calls, 1)
				assertDataSourceEvent(t, f.events.calls[0], "acme", "alice", "prod-db", model.EventActionRotate, model.DataSourceTypeHTTP)
				raw, e := json.Marshal(f.events.calls)
				require.NoError(t, e)
				require.NotContains(t, string(raw), "customer-secret")
			} else {
				require.Empty(t, f.events.calls)
			}
			require.Zero(t, f.factories)
			require.Empty(t, f.creds.credentials)
		})
	}
}

func TestSourceLifecycleGitBackendOwnershipFailures(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"rotate", "rename"} {
		for _, stage := range []string{"lock", "reload", "references", "write", "audit"} {
			t.Run(operation+"/"+stage, func(t *testing.T) {
				t.Parallel()
				f := newSourceCredentialFixture(t)
				f.saved.Type = model.DataSourceTypeGit
				f.saved.Config = []byte(`{"repo_url":"https://github.com/acme/repo.git","default_branch":"main"}`)
				f.creds.credentials["prod-db"] = []byte(`{"auth_type":"https","username":"alice","token":"old"}`)
				failure := xerror.New(xerror.KindInternal, "TEST_LIFECYCLE_FAILURE", "backend unavailable")
				locked := false
				f.repo.LockDataSourceForUpdateFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug) error {
					require.Equal(t, slug.Slug("acme"), org)
					require.Equal(t, f.saved.Slug, source)
					if stage == "lock" {
						return failure
					}
					locked = true
					return nil
				}
				read := f.repo.FindBySlugFn
				f.repo.FindBySlugFn = func(ctx context.Context, tx postgres.DBTX, org, source slug.Slug) (*repods.DataSource, error) {
					if locked && stage == "reload" {
						return nil, failure
					}
					return read(ctx, tx, org, source)
				}
				checked := false
				f.repo.DataSourceHasProjectBackendReferencesFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug) (bool, error) {
					require.True(t, locked)
					require.Equal(t, slug.Slug("acme"), org)
					require.Equal(t, f.saved.Slug, source)
					if stage == "references" {
						return false, failure
					}
					checked = true
					return operation == "rename", nil
				}
				write := func() (*repods.DataSource, error) {
					require.True(t, checked)
					if stage == "write" {
						return nil, failure
					}
					return &f.saved, nil
				}
				f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
					require.Equal(t, "New name", p.Name)
					return write()
				}
				f.repo.UpdateCredentialsFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateCredentialsParams) (*repods.DataSource, error) {
					require.Equal(t, slug.Slug("credential-prod-db"), p.CredentialSlug)
					return write()
				}
				if stage == "audit" {
					f.events.err = failure
				}
				var err error
				if operation == "rename" {
					_, err = f.svc.Update(t.Context(), "acme", "prod-db", model.SystemEventActor(), &UpdateParams{Name: "New name"})
				} else {
					_, err = f.svc.UpdateCredentials(t.Context(), "acme", "prod-db", model.SystemEventActor(), &UpdateCredentialsParams{Credentials: map[string]any{"auth_type": "https"}})
					if !checked {
						require.Contains(t, string(f.creds.credentials["prod-db"]), "old")
					}
				}
				require.ErrorIs(t, err, failure)
				require.Zero(t, f.factories)
				if stage != "audit" {
					require.Empty(t, f.events.calls)
				}
			})
		}
	}
}

func TestSourceLifecycleGitLabRepositorySelection(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"resolve", "stale", "write", "lost access", "audit unavailable", "probe", "success"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeGitlab
			f.saved.Config = []byte(`{"base_path":"reports"}`)
			f.saved.Name = ""
			f.saved.ReadOnly = true
			f.saved.Credential = &repods.CredentialMetadata{Kind: "oauth2_grant", Slug: "gitlab-app", Status: "active"}
			owner := credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "prod-db"}
			repository := credentialssvc.ProviderRepository{ID: "42", Name: "repo", FullName: "acme/repo", WebURL: "https://gitlab.com/acme/repo", CloneURL: "https://gitlab.com/acme/repo.git", DefaultBranch: "main"}
			failure := xerror.New(xerror.KindInternal, "TEST_LIFECYCLE_FAILURE", "private provider failure")
			f.creds.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				require.Equal(t, owner, p.Owner)
				return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, PlaintextJSON: []byte(`{"access_token":"synthetic-private"}`)}, nil
			}
			saved := false
			f.creds.resolveRepositoryFn = func(_ context.Context, p credentialssvc.ResolveProviderRepositoryParams) (credentialssvc.ProviderRepository, error) {
				require.Equal(t, owner, p.Owner)
				require.Equal(t, "gitlab", p.Provider)
				require.Equal(t, "42", p.RepositoryID)
				if stage == "resolve" || saved && stage == "lost access" {
					return credentialssvc.ProviderRepository{}, failure
				}
				if saved && stage == "audit unavailable" {
					return credentialssvc.ProviderRepository{}, credentialssvc.ErrCredentialAuditUnavailable
				}
				return repository, nil
			}
			f.repo.LockDataSourceForUpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				if stage == "stale" {
					f.saved.ConnectionTestRevision++
				}
				return nil
			}
			f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
				require.Equal(t, owner.OrgSlug, org)
				require.Equal(t, owner.DataSourceSlug, source)
				require.Equal(t, "repo", p.Name)
				require.True(t, p.ReadOnly && p.ReadOnlySet)
				require.Contains(t, string(p.ConfigJSON), "reports")
				require.NotContains(t, string(p.ConfigJSON), "synthetic-private")
				require.NotContains(t, string(p.ConfigJSON), repository.CloneURL)
				if stage == "write" {
					return nil, failure
				}
				saved = true
				f.saved.Name = p.Name
				f.saved.Config = p.ConfigJSON
				f.saved.ConnectionTestRevision++
				return &f.saved, nil
			}
			var diagnostic string
			f.repo.MarkTestFailureFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, rev int64, msg string, _ json.RawMessage) (*repods.DataSource, error) {
				require.Equal(t, int64(8), rev)
				diagnostic = msg
				return &f.saved, nil
			}
			if stage == "probe" {
				f.probeErr = ErrConnectionFailed.WithPublicDetail("unreachable")
			}
			got, err := f.svc.SelectProviderRepository(t.Context(), "acme", "prod-db", model.UserEventActor("alice"), SelectProviderRepositoryParams{RepositoryID: "42"})
			switch stage {
			case "success":
				require.NoError(t, err)
				require.Equal(t, "repo", got.Name)
				require.Equal(t, 1, f.probes)
			case "probe":
				require.ErrorIs(t, err, ErrInvalidInput)
				require.Equal(t, "unreachable", diagnostic)
			case "lost access":
				require.ErrorIs(t, err, failure)
				require.Contains(t, diagnostic, "no longer accessible")
				require.NotContains(t, diagnostic, "private")
			case "audit unavailable":
				require.ErrorIs(t, err, credentialssvc.ErrCredentialAuditUnavailable)
				require.Empty(t, diagnostic)
			case "stale":
				require.ErrorIs(t, err, ErrConnectionTestConflict)
			default:
				require.ErrorIs(t, err, failure)
			}
			if stage == "stale" || stage == "resolve" || stage == "write" {
				require.False(t, saved)
				require.Empty(t, f.events.calls)
			} else {
				require.True(t, saved)
				require.Len(t, f.events.calls, 1)
			}
			if stage != "success" {
				require.Nil(t, got)
			}
		})
	}
}

type failingSourceSecretStore struct {
	*fakeCredentialService
	create func(credentialssvc.CreateStaticSecretParams) error
}

func (s failingSourceSecretStore) CreateStaticSecret(_ context.Context, p credentialssvc.CreateStaticSecretParams) (credentialssvc.CredentialMetadata, error) {
	return credentialssvc.CredentialMetadata{}, s.create(p)
}

func TestSourceLifecycleStaticSecretOwnerOnFailure(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"create", "replace"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			failure := xerror.New(xerror.KindInternal, "TEST_LIFECYCLE_FAILURE", "credential unavailable")
			actor := model.UserEventActor("alice")
			f.svc.credentials = failingSourceSecretStore{f.creds, func(p credentialssvc.CreateStaticSecretParams) error {
				require.Equal(t, credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "prod-db"}, p.Owner)
				require.Equal(t, operation == "replace", p.Replace)
				require.Equal(t, actor, p.Actor)
				require.JSONEq(t, `{"username":"app","password":"synthetic-private"}`, string(p.PlaintextJSON))
				return failure
			}}
			credentials := map[string]any{"username": "app", "password": "synthetic-private"}
			var err error
			if operation == "create" {
				_, err = f.svc.Create(t.Context(), "acme", actor, &CreateParams{Name: f.saved.Name, Slug: f.saved.Slug, Type: f.saved.Type, ConfigJSON: f.saved.Config, Credentials: credentials})
			} else {
				_, err = f.svc.UpdateCredentials(t.Context(), "acme", "prod-db", actor, &UpdateCredentialsParams{Credentials: credentials})
			}
			require.ErrorIs(t, err, failure)
			require.NotContains(t, xerror.PublicDetail(err), "synthetic-private")
			require.Zero(t, f.factories)
			require.Empty(t, f.events.calls)
		})
	}
}

func TestSourceLifecycleHTTPGrantCreationAborts(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"pending", "save", "configure"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			failure := xerror.New(xerror.KindInternal, "TEST_OAUTH_FAILURE", "cannot save app")
			owner := credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "prod-db"}
			f.creds.createPendingOAuthFn = func(_ context.Context, p credentialssvc.CreatePendingOAuthCredentialParams) (credentialssvc.CredentialMetadata, error) {
				require.Equal(t, owner, p.Owner)
				require.False(t, p.Replace)
				if stage == "pending" {
					return credentialssvc.CredentialMetadata{}, failure
				}
				return credentialssvc.CredentialMetadata{Slug: "pending-app"}, nil
			}
			f.repo.CreateFn = func(_ context.Context, _ postgres.DBTX, org slug.Slug, p *repods.CreateParams) (*repods.DataSource, error) {
				require.NotEqual(t, "pending", stage)
				require.Equal(t, owner.OrgSlug, org)
				require.Equal(t, owner.DataSourceSlug, p.Slug)
				require.Equal(t, slug.Slug("pending-app"), p.CredentialSlug)
				if stage == "save" {
					return nil, failure
				}
				return &repods.DataSource{Slug: p.Slug, Type: p.Type}, nil
			}
			f.creds.ConfigureHTTPOAuthAppFn = func(_ context.Context, p credentialssvc.ConfigureHTTPOAuthAppParams) error {
				require.Equal(t, "configure", stage)
				require.Equal(t, owner, p.Owner)
				return failure
			}
			got, err := f.svc.Create(t.Context(), "acme", model.UserEventActor("alice"), &CreateParams{Name: "App", Slug: "prod-db", Type: model.DataSourceTypeHTTP, ConfigJSON: []byte(`{"base_url":"https://api.example/v1"}`), Credentials: httpOAuthCredentials()})
			require.ErrorIs(t, err, failure)
			require.Nil(t, got)
			require.Empty(t, f.events.calls)
			require.Empty(t, f.creds.credentials)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleHTTPGrantConnectionFailures(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"missing", "static", "pending", "active", "probe"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeHTTP
			f.saved.Config = []byte(`{"base_url":"https://api.example/v1"}`)
			if stage == "missing" {
				f.repo.FindBySlugFn = nil
			}
			if stage == "static" {
				f.saved.Credential = &repods.CredentialMetadata{Kind: "static_secret", Slug: "app", Status: "active"}
			} else {
				f.saved.Credential = &repods.CredentialMetadata{Kind: "oauth2_grant", Slug: "app", Provider: "http", Status: "active"}
				if stage == "pending" {
					f.saved.Credential.Status = "pending"
				}
			}
			actor := model.UserEventActor("alice")
			failure := xerror.New(xerror.KindInternal, "TEST_CONNECT_FAILURE", "authorization unavailable")
			f.creds.ConnectHTTPOAuthFn = func(_ context.Context, p credentialssvc.StartOAuthInstallParams) (*credentialssvc.ProviderConnectorInstall, error) {
				require.Equal(t, credentialssvc.CredentialOwner{OrgSlug: "acme", DataSourceSlug: "prod-db"}, p.Owner)
				require.Equal(t, actor, p.Actor)
				require.True(t, p.MoreTime)
				if stage == "pending" {
					require.Equal(t, credentialssvc.OAuthInstallIntentCreate, p.Intent)
				} else {
					require.Equal(t, credentialssvc.OAuthInstallIntentRotate, p.Intent)
				}
				if stage == "probe" {
					return nil, nil //nolint:nilnil // Client credentials complete without a browser install.
				}
				return nil, failure
			}
			f.creds.credentials["prod-db"] = []byte(`{"bearer_token":"synthetic-private"}`)
			f.probeErr = ErrConnectionFailed
			got, err := f.svc.ConnectHTTPOAuth(t.Context(), "acme", "prod-db", actor, true)
			require.Nil(t, got)
			switch stage {
			case "missing":
				require.ErrorIs(t, err, repods.ErrDataSourceNotFound)
			case "static", "probe":
				require.ErrorIs(t, err, ErrInvalidInput)
			default:
				require.ErrorIs(t, err, failure)
			}
			if stage == "probe" {
				require.Equal(t, 1, f.probes)
			} else {
				require.Zero(t, f.factories)
			}
			require.Empty(t, f.events.calls)
		})
	}
}

func TestSourceLifecycleRejectsConcurrentRevisionChanges(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"credential lookup", "locking"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.creds.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				require.Equal(t, slug.Slug("prod-db"), p.Owner.DataSourceSlug)
				if stage == "credential lookup" {
					f.saved.ConnectionTestRevision++
				}
				return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindStaticSecret, PlaintextJSON: []byte(`{"username":"app","password":"old"}`)}, nil
			}
			f.repo.LockDataSourceForUpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				require.Equal(t, "locking", stage)
				f.saved.ConnectionTestRevision++
				return nil
			}
			got, err := f.svc.Update(t.Context(), "acme", "prod-db", model.SystemEventActor(), &UpdateParams{Name: "Change"})
			require.ErrorIs(t, err, ErrConnectionTestConflict)
			require.Nil(t, got)
			require.Empty(t, f.events.calls)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleProviderCredentialsRequireOnboarding(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		typ    model.DataSourceType
		config string
	}{
		{model.DataSourceTypeGoogleWorkspace, `{"access_mode":"selected_files"}`},
		{model.DataSourceTypeGithub, `{"repository":{"id":"42"}}`},
		{model.DataSourceTypeGitlab, `{"repository":{"id":"42"}}`},
	} {
		t.Run(tc.typ.String(), func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.Type = tc.typ
			f.saved.Config = []byte(tc.config)
			got, err := f.svc.UpdateCredentials(t.Context(), "acme", "prod-db", model.UserEventActor("alice"), &UpdateCredentialsParams{Credentials: map[string]any{"token": "synthetic-private"}})
			require.Nil(t, got)
			require.ErrorIs(t, err, ErrInvalidInput)
			require.ErrorContains(t, err, "provider authorization")
			require.Empty(t, f.creds.credentials)
			require.Empty(t, f.events.calls)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleRejectsInvalidCreateInput(t *testing.T) {
	t.Parallel()
	for name, p := range map[string]*CreateParams{
		"missing":                nil,
		"workspace":              {Name: "Drive", Type: model.DataSourceTypeGoogleWorkspace, ConfigJSON: []byte(`{}`)},
		"unknown binding":        {Name: "GitHub", Type: model.DataSourceTypeGithub, ConfigJSON: []byte(`{"repository_id":"42"}`)},
		"missing binding":        {Name: "GitHub", Type: model.DataSourceTypeGithub, ConfigJSON: []byte(`{}`)},
		"bad slug":               {Slug: "bad slug", Name: "App", Type: model.DataSourceTypeHTTP, ConfigJSON: []byte(`{"base_url":"https://api.example"}`)},
		"mixed oauth":            {Name: "App", Type: model.DataSourceTypeHTTP, ConfigJSON: []byte(`{"base_url":"https://api.example"}`), Credentials: map[string]any{"oauth": httpOAuthCredentials()["oauth"], "bearer_token": "synthetic-private"}},
		"invalid oauth payload":  {Name: "App", Type: model.DataSourceTypeHTTP, ConfigJSON: []byte(`{"base_url":"https://api.example"}`), Credentials: map[string]any{"oauth": make(chan int)}},
		"invalid static payload": {Name: "App", Type: model.DataSourceTypeHTTP, ConfigJSON: []byte(`{"base_url":"https://api.example"}`), Credentials: map[string]any{"token": make(chan int)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			got, err := f.svc.Create(t.Context(), "acme", model.UserEventActor("alice"), p)
			require.Nil(t, got)
			if name == "unknown binding" {
				require.ErrorIs(t, err, xerror.Unavailable(xerror.DataSource))
			} else {
				require.ErrorIs(t, err, ErrInvalidInput)
			}
			require.NotContains(t, xerror.PublicDetail(err), "synthetic-private")
			require.Empty(t, f.creds.credentials)
			require.Empty(t, f.events.calls)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleWorkspaceConsentEdits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, current, candidate string }{
		{"malformed", `{"access_mode":"selected_files"}`, "{"},
		{"invalid mode", `{"access_mode":"selected_files"}`, `{"access_mode":"bad"}`},
		{"legacy all-files mode", `{"access_mode":"selected_files"}`, `{"access_mode":"all_files"}`},
		{"invalid stored mode", `{"access_mode":"bad"}`, `{}`},
		{"keep consent", `{"access_mode":"selected_files"}`, `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.Type = model.DataSourceTypeGoogleWorkspace
			f.saved.Config = []byte(tc.current)
			f.saved.ReadOnly = true
			f.saved.Credential = &repods.CredentialMetadata{Kind: "oauth2_grant", Slug: "drive", Status: "active", Provider: "google_workspace"}
			f.creds.credentials["prod-db"] = []byte(`{"access_token":"synthetic-private"}`)
			f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
				require.Equal(t, "keep consent", tc.name)
				require.JSONEq(t, tc.current, string(p.ConfigJSON))
				return nil, ErrConnectionTestConflict
			}
			got, err := f.svc.Update(t.Context(), "acme", "prod-db", model.UserEventActor("alice"), &UpdateParams{ConfigJSON: []byte(tc.candidate)})
			require.Nil(t, got)
			switch tc.name {
			case "invalid stored mode":
				require.ErrorIs(t, err, ErrInvalidInput)
				require.Contains(t, xerror.PublicDetail(err), "Connect Google")
			case "keep consent":
				require.ErrorIs(t, err, ErrConnectionTestConflict)
			default:
				require.ErrorIs(t, err, ErrInvalidInput)
			}
			require.Empty(t, f.events.calls)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleDeleteRestoreLookupFailures(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"lock", "delete lookup", "restore lookup"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.repo.FindBySlugFn = nil
			f.repo.LockDataSourceForUpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				if stage == "lock" {
					return ErrConnectionTestConflict
				}
				return nil
			}
			f.repo.DeleteFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				t.Fatal("cannot delete without the locked source")
				return nil
			}
			f.repo.RestoreFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug) error {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, f.saved.Slug, source)
				return nil
			}
			var err error
			if stage == "restore lookup" {
				err = f.svc.Restore(t.Context(), "acme", "prod-db", model.SystemEventActor())
			} else {
				err = f.svc.Delete(t.Context(), "acme", "prod-db", model.SystemEventActor())
			}
			if stage == "lock" {
				require.ErrorIs(t, err, ErrConnectionTestConflict)
			} else {
				require.ErrorIs(t, err, repods.ErrDataSourceNotFound)
			}
			require.Empty(t, f.events.calls)
		})
	}
}

func TestSourceLifecycleReviewedWriteRequiresSameCredential(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"missing", "replaced", "during resolution", "during probe", "probe failure", "record failure", "read failure", "success"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			f.saved.ReadOnly = true
			updated := time.Unix(100, 0)
			if stage != "missing" {
				f.saved.Credential = &repods.CredentialMetadata{Kind: "static_secret", Slug: "database-login", Status: "active", UpdatedAt: updated}
			}
			source, err := toDataSourceFromRepo(&f.saved)
			require.NoError(t, err)
			digest := source.WriteModeReviewDigest("acme")
			rotate := func() {
				next := *f.saved.Credential
				next.UpdatedAt = updated.Add(time.Second)
				f.saved.Credential = &next
			}
			f.creds.resolveRuntimeFn = func(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				require.Equal(t, credentialssvc.RuntimeCredentialVersion("database-login", updated), p.ExpectedVersion)
				if stage == "replaced" {
					return credentialssvc.RuntimeCredential{}, credentialssvc.ErrRuntimeCredentialChanged
				}
				if stage == "during resolution" {
					rotate()
				}
				return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindStaticSecret, PlaintextJSON: []byte(`{"username":"app","password":"synthetic-private"}`)}, nil
			}
			if stage == "probe failure" {
				f.probeErr = ErrConnectionFailed
			}
			f.repo.LockDataSourceForUpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				require.Equal(t, 1, f.probes)
				if stage == "during probe" {
					rotate()
				}
				return nil
			}
			f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
				require.True(t, p.ReadOnlySet)
				require.False(t, p.ReadOnly)
				f.saved.ReadOnly = false
				f.saved.ConnectionTestRevision++
				return &f.saved, nil
			}
			failure := xerror.New(xerror.KindInternal, "TEST_FINALIZE_FAILURE", "verification unavailable")
			f.repo.MarkTestSuccessFn = func(_ context.Context, _ postgres.DBTX, _, _ slug.Slug, p *repods.MarkTestSuccessParams) (*repods.DataSource, error) {
				require.Equal(t, int64(8), p.ExpectedRevision)
				if stage == "record failure" {
					return nil, failure
				}
				if stage == "read failure" {
					f.repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
						return nil, failure
					}
				}
				return &f.saved, nil
			}
			got, err := f.svc.Update(t.Context(), "acme", "prod-db", model.UserEventActor("alice"), &UpdateParams{ReadOnlySet: true, WriteModeReviewDigest: digest})
			switch stage {
			case "success":
				require.NoError(t, err)
				require.False(t, got.ReadOnly)
				require.Equal(t, 1, f.probes)
				require.Len(t, f.events.calls, 1)
				return
			case "missing":
				require.ErrorIs(t, err, ErrInvalidInput)
			case "probe failure":
				require.ErrorIs(t, err, ErrConnectionFailed)
			case "record failure", "read failure":
				require.ErrorIs(t, err, failure)
			default:
				require.ErrorIs(t, err, ErrConnectionTestConflict)
			}
			require.Nil(t, got)
			require.Empty(t, f.events.calls)
			if stage == "missing" || stage == "replaced" || stage == "during resolution" {
				require.Zero(t, f.factories)
			}
			if stage != "read failure" && stage != "record failure" {
				require.True(t, f.saved.ReadOnly)
			}
		})
	}
}

func TestSourceLifecycleDisabledConnectorRejectsCredentialOperations(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"create", "replace", "connect", "install", "review"} {
		t.Run(operation, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			registry, err := connector.NewRegistry([]string{}, nil)
			require.NoError(t, err)
			f.svc.connectorRegistry = registry
			actor := model.UserEventActor("alice")
			switch operation {
			case "create":
				_, err = f.svc.Create(t.Context(), "acme", actor, &CreateParams{Name: f.saved.Name, Type: f.saved.Type, ConfigJSON: f.saved.Config})
			case "replace":
				_, err = f.svc.UpdateCredentials(t.Context(), "acme", "prod-db", actor, &UpdateCredentialsParams{Credentials: map[string]any{"username": "app", "password": "synthetic-private"}})
			case "connect":
				f.saved.Type = model.DataSourceTypeHTTP
				f.saved.Config = []byte(`{"base_url":"https://api.example"}`)
				f.saved.Credential = &repods.CredentialMetadata{Kind: "oauth2_grant", Slug: "app", Provider: "http", Status: "active"}
				_, err = f.svc.ConnectHTTPOAuth(t.Context(), "acme", "prod-db", actor, false)
			case "install":
				_, err = f.svc.StartProviderDataSourceInstall(t.Context(), "acme", actor, "hubspot", &StartProviderDataSourceInstallParams{Name: "Contact source", Type: model.DataSourceTypeHubSpot, ConfigJSON: []byte(`{}`)})
			case "review":
				f.saved.ReadOnly = true
				source, e := toDataSourceFromRepo(&f.saved)
				require.NoError(t, e)
				_, err = f.svc.Update(t.Context(), "acme", "prod-db", actor, &UpdateParams{ReadOnlySet: true, WriteModeReviewDigest: source.WriteModeReviewDigest("acme")})
			}
			require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
			require.Empty(t, f.creds.credentials)
			require.Empty(t, f.events.calls)
			require.Zero(t, f.factories)
		})
	}
}

func TestSourceLifecycleTimeoutEditDoesNotResolveCredentials(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"lock", "lookup", "write", "projection", "audit", "success"} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			f := newSourceCredentialFixture(t)
			failure := xerror.New(xerror.KindInternal, "TEST_EDIT_FAILURE", "edit unavailable")
			f.creds.resolveRuntimeFn = func(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				t.Fatal("timeout edit resolved credentials")
				return credentialssvc.RuntimeCredential{}, failure
			}
			if stage == "lock" {
				f.repo.LockDataSourceForUpdateFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error { return failure }
			}
			if stage == "lookup" {
				f.repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
					return nil, failure
				}
			}
			f.repo.UpdateFn = func(_ context.Context, _ postgres.DBTX, org, source slug.Slug, p *repods.UpdateParams) (*repods.DataSource, error) {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, f.saved.Slug, source)
				require.JSONEq(t, `{"host":"db.example.com","port":5432,"database":"app","connect_timeout":25}`, string(p.ConfigJSON))
				if stage == "write" {
					return nil, failure
				}
				saved := f.saved
				saved.Config = p.ConfigJSON
				return &saved, nil
			}
			if stage == "audit" {
				f.events.err = failure
			}
			got, err := f.svc.Update(t.Context(), "acme", "prod-db", model.UserEventActor("alice"), &UpdateParams{ConnectionTimeoutSeconds: new(25), ValidateDelegatedResult: func(ds *DataSource) error {
				require.Equal(t, f.saved.Slug, ds.Slug)
				if stage == "projection" {
					return failure
				}
				return nil
			}})
			if stage == "success" {
				require.NoError(t, err)
				require.NotNil(t, got)
				require.Len(t, f.events.calls, 1)
			} else {
				require.ErrorIs(t, err, failure)
				require.Nil(t, got)
				if stage != "audit" {
					require.Empty(t, f.events.calls)
				}
			}
			require.Zero(t, f.factories)
		})
	}
}
