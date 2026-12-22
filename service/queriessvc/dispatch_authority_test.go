package queriessvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestDispatchGuardReleasesLocalCapacityOnDenial(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	guard := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	denied := xerror.Unexpected().Detail("source withdrawn")
	revoked := providercall.WithCheck(ctx, func(context.Context) error { return denied })
	queued := authorization.WithQueuedPublication(guard, authorization.QueuedPublication{})
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		kind  model.DataSourceType
		saved bool
		want  error
	}{
		{"missing check", ctx, model.DataSourceTypePostgres, true, authorization.ErrQueuedAuthorityLost},
		{"withdrawn", revoked, model.DataSourceTypePostgres, true, denied},
		{"no publication", guard, model.DataSourceTypeGithub, false, authorization.ErrQueuedAuthorityLost},
		{"missing repository binding", queued, model.DataSourceTypeGithub, false, authorization.ErrQueuedAuthorityLost},
		{"missing collection", queued, model.DataSourceTypeMongoDB, false, authorization.ErrQueuedAuthorityLost},
		{"missing session", queued, model.DataSourceTypeSnowflake, false, authorization.ErrQueuedAuthorityLost},
		{"writable saved session", guard, model.DataSourceTypeSnowflake, true, authorization.ErrQueuedAuthorityLost},
		{"writable saved project", guard, model.DataSourceTypeBigQuery, true, authorization.ErrQueuedAuthorityLost},
		{"missing project", queued, model.DataSourceTypeBigQuery, false, authorization.ErrQueuedAuthorityLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := localConnectorExecutor{admission: newLocalConnectorAdmission()}
			request := ConnectorExecutionRequest{OrganizationSlug: "team", DataSourceSlug: "feed", ConcurrencyLimit: 1, DataSourceType: tc.kind}
			if tc.saved {
				request.DelegatedQuery = &DelegatedSavedQuery{Slug: "daily"}
			} else {
				request.QueuedSource = &QueuedConnectorSource{JobID: 1}
			}
			out, err := executor.ExecuteConnector(tc.ctx, request)
			require.Nil(t, out)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, executor.admission.queues)
			require.Zero(t, executor.admission.active)
		})
	}
}

func TestDispatchGuardBigQueryCredentialBoundary(t *testing.T) {
	t.Parallel()
	for _, saved := range []bool{false, true} {
		request := ConnectorExecutionRequest{DataSourceType: model.DataSourceTypeBigQuery, ConfigJSON: []byte(`{"project_id":"saved-project"}`), StatementJSON: []byte(`{"sql":"SELECT * FROM analytics.orders"}`)}
		if saved {
			request.DelegatedQuery = &DelegatedSavedQuery{Slug: "daily"}
			request.Limits.ReadOnly = true
		} else {
			request.QueuedSource = &QueuedConnectorSource{JobID: 1}
		}
		ctx := t.Context()
		_, err := request.BindDelegatedBigQuery(ctx)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		guard := providercall.WithCheck(ctx, func(context.Context) error { return nil })
		_, err = request.BindDelegatedBigQuery(guard)
		require.ErrorIs(t, err, xerror.InvalidCredentials())
		require.Equal(t, saved, request.Limits.ReadOnly)
	}
}

type dispatchCredentials struct {
	credentialssvc.Service
	request credentialssvc.ResolveRuntimeCredentialParams
	runtime credentialssvc.RuntimeCredential
	err     error
	calls   int
}

func (c *dispatchCredentials) ResolveRuntimeCredential(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	c.calls++
	c.request = p
	return c.runtime, c.err
}

func dispatchSource(kind model.DataSourceType) *datasourcessvc.DataSource {
	return &datasourcessvc.DataSource{Slug: "feed", Type: kind, IsActive: true, ReadOnly: true, ConnectionRevision: 3, Config: []byte(`{}`), Credential: &credentialssvc.CredentialMetadata{Slug: "access", UpdatedAt: time.Unix(100, 0), Kind: credentialssvc.CredentialKindStaticSecret, Status: credentialssvc.CredentialStatusActive}}
}

func TestQueuedSourceCredentialPinFailures(t *testing.T) {
	t.Parallel()
	failure := xerror.Unexpected().Detail("source unavailable")
	lost := authorization.ErrQueuedAuthorityLost
	for _, tc := range []struct {
		name                     string
		lookupErr, credentialErr error
		reference                string
		want                     error
	}{
		{"deleted", datasourcessvc.ErrDataSourceNotFound, nil, "", lost},
		{"lookup failed", failure, nil, "", failure},
		{"rotated", nil, credentialssvc.ErrRuntimeCredentialChanged, "", lost},
		{"another owner", nil, nil, "other/next", lost},
		{"static revision changed", nil, nil, "access/next", lost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saved := dispatchSource(model.DataSourceTypeHTTP)
			ds := &preparationSource{t: t, source: saved, err: tc.lookupErr}
			creds := &dispatchCredentials{err: tc.credentialErr}
			if tc.credentialErr == nil {
				creds.runtime = credentialssvc.RuntimeCredential{Version: tc.reference, PlaintextJSON: []byte("fixture")}
			}
			s := service{txm: &testutil.FakeTransactionManager{}, datasourcesSvc: ds, credentials: creds}
			ctx := authorization.WithStandingCompletionPublication(t.Context(), 1, func(context.Context, postgres.DBTX) error { return nil })
			pin := &QueuedConnectorSource{JobID: 1, ConnectionRevision: saved.ConnectionRevision}
			_, config, secret, digest, version, ref, err := s.resolveQueuedExecutionPayload(ctx, "team", "feed", saved, pin)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, config)
			require.Nil(t, secret)
			require.Empty(t, digest)
			require.Empty(t, version)
			require.Empty(t, ref)
			require.Equal(t, 1, ds.calls)
			if tc.lookupErr != nil {
				require.Zero(t, creds.calls)
				return
			}
			require.Equal(t, 1, creds.calls)
			require.Equal(t, credentialssvc.CredentialOwner{OrgSlug: "team", DataSourceSlug: "feed"}, creds.request.Owner)
			require.Equal(t, credentialssvc.RuntimeCredentialVersion("access", saved.Credential.UpdatedAt), creds.request.ExpectedVersion)
			if tc.credentialErr == nil {
				require.Equal(t, make([]byte, len("fixture")), creds.runtime.PlaintextJSON)
			}
		})
	}
}

func TestDelegatedSourceCredentialFailures(t *testing.T) {
	t.Parallel()
	saved := dispatchSource(model.DataSourceTypeHTTP)
	p := &preparedExecution{savedQuery: &DelegatedSavedQuery{Slug: "daily"}, statementJSON: []byte(`{"method":"GET"}`)}
	saved.Credential.Kind = credentialssvc.CredentialKindOAuth2Grant
	saved.Credential.OAuth.Provider = saved.Type.String()
	for _, tc := range []struct {
		name    string
		kind    credentialssvc.CredentialKind
		version string
	}{
		{"changed authentication method", credentialssvc.CredentialKindStaticSecret, "access/next"},
		{"changed credential owner", credentialssvc.CredentialKindOAuth2Grant, "other/next"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			creds := &dispatchCredentials{runtime: credentialssvc.RuntimeCredential{Kind: tc.kind, Version: tc.version, PlaintextJSON: []byte("fixture")}}
			// A renewal accepted by mistake would reach the missing delegation
			// binding and return ErrQueuedDelegationDenied instead.
			s := service{credentials: creds, txm: &testutil.FakeTransactionManager{}}
			_, runtime, err := s.resolveDelegatedQueryCredential(t.Context(), "team", "feed", saved, p, model.EventActor{})
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			require.Empty(t, runtime)
			require.Equal(t, make([]byte, len("fixture")), creds.runtime.PlaintextJSON)
			require.Equal(t, credentialssvc.CredentialOwner{OrgSlug: "team", DataSourceSlug: "feed"}, creds.request.Owner)
			require.Equal(t, 1, creds.calls)
		})
	}
	saved = dispatchSource(model.DataSourceTypeGoogleWorkspace)
	saved.Credential.Kind = credentialssvc.CredentialKindOAuth2Grant
	saved.Credential.OAuth.Provider = saved.Type.String()
	saved.Credential.OAuth.Account.ID = "account"
	saved.Credential.OAuth.Scopes = []string{"openid", "email", googleworkspace.FileScope}
	saved.Credential.OAuth.AccessTokenExpiresAt = time.Now().Add(time.Hour)
	p.statementJSON = []byte(`{"type":"google_workspace","resource":"spreadsheet","spreadsheet_id":"book","operation":"read","worksheet_id":0,"range":"A1:A2"}`)
	for _, cause := range []error{credentialssvc.ErrCredentialNotFound, credentialssvc.ErrProviderGrantRevoked, credentialssvc.ErrRuntimeCredentialChanged} {
		guard := providercall.WithCheck(t.Context(), func(context.Context) error { return cause })
		creds := &dispatchCredentials{err: providercall.CheckDispatch(guard)}
		ds := &preparationSource{t: t, source: saved}
		s := service{credentials: creds, datasourcesSvc: ds, txm: &testutil.FakeTransactionManager{}}
		_, runtime, err := s.resolveDelegatedQueryCredential(t.Context(), "team", "feed", saved, p, model.EventActor{})
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		require.Empty(t, runtime)
		ctx := authorization.WithStandingCompletionPublication(t.Context(), 1, func(context.Context, postgres.DBTX) error { return nil })
		if !xerror.Is(cause, credentialssvc.ErrRuntimeCredentialChanged) {
			_, _, secret, _, _, _, err := s.resolveQueuedExecutionPayload(ctx, "team", "feed", saved, &QueuedConnectorSource{JobID: 1, ConnectionRevision: 3})
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			require.Nil(t, secret)
		}
	}
}

type dispatchRepositorySource struct {
	*preparationSource
	auth *datasourcessvc.GitExecutionAuth
}

func (ds *dispatchRepositorySource) ResolveGitExecutionAuth(ctx context.Context, org, source slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	require.True(ds.t, providercall.HasCheck(ctx))
	require.Equal(ds.t, slug.Slug("team"), org)
	require.Equal(ds.t, slug.Slug("feed"), source)
	return ds.auth, nil
}

func TestQueuedSourceRepositoryRecheckedAfterResolution(t *testing.T) {
	t.Parallel()
	saved := dispatchSource(model.DataSourceTypeGithub)
	saved.Config = []byte(`{"repository":{"id":"42","name":"orders","full_name":"team/orders","web_url":"https://github.com/team/orders"}}`)
	for _, tc := range []struct {
		name             string
		delegated, stale bool
		want             error
	}{
		{"queued changed credential", false, true, authorization.ErrQueuedAuthorityLost},
		{"queued revoked publication", false, false, authorization.ErrQueuedDelegationDenied},
		{"delegated changed credential", true, true, authorization.ErrQueuedAuthorityLost},
		{"delegated missing binding", true, false, authorization.ErrQueuedDelegationDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := &datasourcessvc.GitExecutionAuth{
				GitHubFileRead:       &datasourcessvc.GitHubFileReadAccess{},
				DataSourceType:       saved.Type,
				GitConfigurationHash: model.GitConfigurationHash(saved.Config),
				CredentialReference:  credentialssvc.RuntimeCredentialVersion("access", saved.Credential.UpdatedAt),
				CredentialsJSON:      []byte("fixture"),
			}
			if tc.stale {
				auth.CredentialReference = "old"
			}
			ds := &dispatchRepositorySource{preparationSource: &preparationSource{t: t, source: saved}, auth: auth}
			s := service{txm: &testutil.FakeTransactionManager{}, datasourcesSvc: ds}
			if tc.delegated {
				p := &preparedExecution{savedQuery: &DelegatedSavedQuery{Slug: "daily"}, statementJSON: []byte(`{"type":"file","operation":"read","path":"orders.json"}`)}
				_, runtime, err := s.resolveDelegatedQueryCredential(t.Context(), "team", "feed", saved, p, model.EventActor{})

				require.ErrorIs(t, err, tc.want)
				require.Empty(t, runtime)
				require.Nil(t, p.savedQuery.GitHub)
			} else {
				checks := 0
				ctx := authorization.WithStandingCompletionPublication(t.Context(), 1, func(context.Context, postgres.DBTX) error {
					checks++
					if checks > 1 {
						return authorization.ErrQueuedDelegationDenied
					}
					return nil
				})
				pin := &QueuedConnectorSource{ConnectionRevision: 3, JobID: 1}
				_, _, secret, _, _, _, err := s.resolveQueuedExecutionPayload(ctx, "team", "feed", saved, pin)

				require.ErrorIs(t, err, tc.want)
				require.Nil(t, secret)
				require.Nil(t, pin.GitHub)
			}
			require.Equal(t, make([]byte, len("fixture")), auth.CredentialsJSON)
		})
	}
}
