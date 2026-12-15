package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
)

type bigQueryConsentAudit struct {
	fail    bool
	changes []eventssvc.CreateEventParams
}

func (a *bigQueryConsentAudit) CreateEvent(ctx context.Context, params eventssvc.CreateEventParams) (*model.Event, error) {
	if !postgres.HasTransaction(ctx) || a.fail {
		return nil, xerror.Unexpected().Detail("fixture write consent audit unavailable")
	}
	a.changes = append(a.changes, params)
	return &model.Event{Slug: params.Slug}, nil
}

func checkBigQueryWriteConsent(t *testing.T, stack *datasourcee2e.Stack, fixture bigQueryProviderFixture, owner credentialssvc.CredentialOwner, original *datasourcessvc.DataSource) {
	t.Helper()
	ctx := t.Context()
	user := model.UserEventActor("member")
	org, source := owner.OrgSlug, owner.DataSourceSlug
	read := func() *datasourcessvc.DataSource {
		t.Helper()
		ds, err := fixture.service.FindBySlug(ctx, org, source)
		require.NoError(t, err)
		return ds
	}
	start := func() credentialssvc.ProviderConnectorInstall {
		t.Helper()
		ds := read()
		require.True(t, ds.CanRequestBigQueryWrites())
		install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
			Owner: owner, Provider: "bigquery", Actor: user, Intent: credentialssvc.OAuthInstallIntentEnableBigQueryWrites,
			IncludeWriteScopes: true, ExpectedSourceRevision: &ds.ConnectionRevision, ExpectedCredentialSlug: ds.Credential.Slug,
		})
		require.NoError(t, err)
		require.Equal(t, credentialssvc.OAuthInstallIntentEnableBigQueryWrites, install.Intent)
		consent, err := url.Parse(install.AuthorizationURL)
		require.NoError(t, err)
		require.Equal(t, "offline", consent.Query().Get("access_type"))
		require.Equal(t, "consent", consent.Query().Get("prompt"))
		require.ElementsMatch(t, []string{"openid", "email", bq.FullScope}, strings.Fields(consent.Query().Get("scope")))
		return install
	}
	audit := &bigQueryConsentAudit{}
	var probeCount atomic.Int32
	endpoint := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "bigquery.googleapis.com", r.Host)
		assert.Equal(t, "/bigquery/v2/projects/saved-project/datasets", r.URL.Path)
		assert.Equal(t, "1", r.URL.Query().Get("maxResults"))
		assert.Equal(t, "Bearer oauth-write", r.Header.Get("Authorization"))
		if probeCount.Add(1) == 1 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"error":{"code":403,"message":"fixture read denied"}}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"datasets":[]}`)
	})
	fixture.provider.Store(&endpoint)
	defer fixture.provider.Store(nil)
	var onProbe func() error
	service := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{
		EventProducer: eventtest.NewProducer(audit),
		ConnectorFactory: func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
			require.False(t, postgres.HasTransaction(ctx))
			require.Equal(t, model.DataSourceTypeBigQuery, kind)
			require.JSONEq(t, string(original.Config), string(config))
			require.NotContains(t, string(credentials), "refresh_token")
			require.Equal(t, original.Credential.Slug, read().Credential.Slug)
			if onProbe != nil {
				require.NoError(t, onProbe())
			}
			return connector.NewConnector(ctx, kind, config, credentials)
		},
	})
	finish := func(install credentialssvc.ProviderConnectorInstall, actor model.EventActor, code string) error {
		t.Helper()
		_, err := service.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
			Provider: "bigquery", State: install.State, Actor: actor, Code: code,
		})
		return err
	}
	checkRuntime := func(ds *datasourcessvc.DataSource, scope string) {
		t.Helper()
		require.True(t, ds.IsActive)
		require.Equal(t, credentialssvc.CredentialStatusActive, ds.Credential.Status)
		require.Equal(t, scope, bq.GrantScope(ds.Credential.OAuth.Scopes))
		runtime, err := stack.Credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{
			Owner: owner, Actor: user, RequireUnexpired: true, ExpectedVersion: credentialssvc.RuntimeCredentialVersion(ds.Credential.Slug, ds.Credential.UpdatedAt),
		})
		require.NoError(t, err)
		defer clear(runtime.PlaintextJSON)
		var payload struct {
			Scopes []string `json:"granted_scopes"`
		}
		require.NoError(t, json.Unmarshal(runtime.PlaintextJSON, &payload))
		require.Equal(t, scope, bq.GrantScope(payload.Scopes))
	}
	assertPreserved := func() {
		t.Helper()
		ds := read()
		require.True(t, ds.ReadOnly)
		require.Equal(t, original.Credential, ds.Credential)
		require.Equal(t, original.ConnectionRevision, ds.ConnectionRevision)
		require.Equal(t, original.LastTestedAt, ds.LastTestedAt)
		require.Empty(t, audit.changes)
		checkRuntime(ds, bq.ReadOnlyScope)
	}
	cancelled := start()
	require.ErrorIs(t, finish(cancelled, model.UserEventActor("other"), "write-grant"), credentialssvc.ErrOAuthStateInvalid)
	_, err := stack.Credentials.ConsumeOAuthInstall(ctx, credentialssvc.ConsumeOAuthInstallParams{Provider: "bigquery", State: cancelled.State, Actor: user})
	require.NoError(t, err)
	require.ErrorIs(t, finish(cancelled, user, "write-grant"), credentialssvc.ErrOAuthStateConsumed)
	assertPreserved()
	for _, code := range []string{"declined-code", "missing-refresh", "read-only-reconnect", "other-account"} {
		attempt := start()
		require.Error(t, finish(attempt, user, code), code)
		require.ErrorIs(t, finish(attempt, user, "write-grant"), credentialssvc.ErrOAuthStateConsumed)
		require.Zero(t, probeCount.Load())
		assertPreserved()
	}
	require.ErrorIs(t, finish(start(), user, "write-grant"), datasourcessvc.ErrConnectionFailed)
	require.EqualValues(t, 1, probeCount.Load())
	assertPreserved()

	// This error happens after the replacement grant and write mode have both been saved in the transaction.
	audit.fail = true
	failed := start()
	require.ErrorContains(t, finish(failed, user, "write-grant"), "fixture write consent audit unavailable")
	require.ErrorIs(t, finish(failed, user, "write-grant"), credentialssvc.ErrOAuthStateConsumed)
	require.EqualValues(t, 2, probeCount.Load())
	assertPreserved()
	audit.fail = false

	onProbe = func() error {
		_, err := fixture.service.Update(ctx, org, source, user, &datasourcessvc.UpdateParams{Name: "Edited during consent"})
		return err
	}
	require.ErrorIs(t, finish(start(), user, "write-grant"), credentialssvc.ErrOAuthIntentConflict)
	changed := read()
	require.Equal(t, "Edited during consent", changed.Name)
	require.Equal(t, original.Credential.Slug, changed.Credential.Slug)
	require.True(t, changed.ReadOnly)
	checkRuntime(changed, bq.ReadOnlyScope)

	onProbe = nil
	stale, authorized := start(), start()
	require.NoError(t, finish(authorized, user, "write-grant"))
	require.ErrorIs(t, finish(authorized, user, "write-grant"), credentialssvc.ErrOAuthStateConsumed)
	require.ErrorIs(t, finish(stale, user, "write-grant"), credentialssvc.ErrOAuthIntentConflict)
	require.EqualValues(t, 4, probeCount.Load())
	saved := read()
	require.Equal(t, source, saved.Slug)
	require.Equal(t, changed.Name, saved.Name)
	require.False(t, saved.ReadOnly)
	require.NotEqual(t, original.Credential.Slug, saved.Credential.Slug)
	require.Equal(t, original.Credential.OAuth.Account.ID, saved.Credential.OAuth.Account.ID)
	require.Greater(t, saved.ConnectionRevision, changed.ConnectionRevision)
	require.NotNil(t, saved.LastTestedAt)
	require.NoError(t, saved.CheckWriteGrant())
	checkRuntime(saved, bq.FullScope)
	require.Len(t, audit.changes, 1)
	require.Equal(t, user.Slug, audit.changes[0].ActorSlug)
	require.Equal(t, model.EventActionUpdate, audit.changes[0].Action)
	require.Equal(t, source, *audit.changes[0].EntitySlug)
}
