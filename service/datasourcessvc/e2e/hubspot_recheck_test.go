package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	hubspotconnector "github.com/Braidplane/braidplane-core/connector/hubspot"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc/provider/hubspot"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestHubSpotOAuthRecheckAfterUninstall(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}

	var refreshStatus atomic.Int32
	var refreshCalls atomic.Int32
	var accountReads atomic.Int32
	var elapsed atomic.Int64
	refreshStatus.Store(http.StatusOK)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/oauth/2026-03/token":
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			accessToken := "initial-access"
			if r.PostForm.Get("grant_type") == "refresh_token" {
				refreshCalls.Add(1)
				switch status := refreshStatus.Load(); status {
				case http.StatusBadRequest:
					w.WriteHeader(http.StatusBadRequest)
					_, _ = fmt.Fprint(w, `{"error":"invalid_request","status":"BAD_REFRESH_TOKEN"}`)
					return
				case http.StatusServiceUnavailable:
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = fmt.Fprint(w, `{"error":"temporarily_unavailable"}`)
					return
				}
				accessToken = "refreshed-access"
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"fixture-refresh","expires_in":%d,"scopes":["oauth","crm.objects.contacts.read"],"hub_id":123}`,
				accessToken, 1800+elapsed.Load()/int64(time.Second))
		case "/account-info/v3/details":
			if got := r.Header.Get("Authorization"); got != "Bearer initial-access" && got != "Bearer refreshed-access" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			accountReads.Add(1)
			_, _ = fmt.Fprint(w, `{"portalId":123,"companyName":"Fixture"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(provider.Close)

	pool := e2edb.OpenIsolatedPostgresPool(t, "HubSpot OAuth recheck")
	org := datasourcee2e.UniqueSlug(t, "hubspot-recheck-org")
	source := datasourcee2e.UniqueSlug(t, "hubspot-recheck")
	datasourcee2e.SeedOrganization(t, pool, org)
	stack := datasourcee2e.NewStack(t, pool)
	adapter, err := hubspot.New(hubspot.Config{
		BaseURL: provider.URL, RedirectURI: provider.URL + "/callback", AllowPlaintext: true,
		ClientID: "fixture-client", ClientSecret: "fixture-secret",
	})
	require.NoError(t, err)
	key := []byte("0123456789abcdef0123456789abcdef")
	encryptor, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": key}, key)
	require.NoError(t, err)
	stack.Credentials, err = credentialssvc.New(stack.Txm, repocredentials.New(), encryptor,
		credentialssvc.ProviderRegistry{"hubspot": adapter},
		testutil.FakeClock{NowFn: func() time.Time { return time.Now().Add(time.Duration(elapsed.Load())) }},
		false,
	)
	require.NoError(t, err)
	svc := stack.Service(t, datasourcee2e.ConnectionTestExecutorFunc(func(ctx context.Context, req datasourcessvc.ConnectionTestRequest) error {
		ctx = transportsecurity.WithPlaintext(ctx)
		var creds hubspotconnector.Credentials
		if err := json.Unmarshal(req.CredentialsJSON, &creds); err != nil {
			return err
		}
		conn, err := hubspotconnector.New(ctx, crm.Config{BaseURL: provider.URL, AllowPrivateHosts: true}, creds)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		return conn.TestConnection(ctx)
	}))

	ctx := t.Context()
	actor := model.ExternalEventActor()
	install, err := svc.StartProviderDataSourceInstall(ctx, org, actor, "hubspot",
		&datasourcessvc.StartProviderDataSourceInstallParams{
			Name: "HubSpot CRM", Slug: source, Type: model.DataSourceTypeHubSpot,
			ConfigJSON: json.RawMessage(`{"timeout_seconds":5}`),
		})
	require.NoError(t, err)
	_, err = svc.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
		Provider: "hubspot", State: install.Install.State, Code: "fixture-code",
	})
	require.NoError(t, err)
	require.True(t, stack.FindDataSource(t, org, source).IsActive)
	require.EqualValues(t, 1, accountReads.Load())
	require.Zero(t, refreshCalls.Load())

	elapsed.Store(int64(time.Hour))
	require.NoError(t, svc.TestExistingConnection(ctx, org, source))
	require.EqualValues(t, 1, refreshCalls.Load())
	require.EqualValues(t, 2, accountReads.Load())

	elapsed.Add(int64(time.Hour))
	refreshStatus.Store(http.StatusServiceUnavailable)
	err = svc.TestExistingConnection(ctx, org, source)
	require.ErrorIs(t, err, credentialssvc.ErrProviderRefreshUnavailable)
	require.Equal(t, "HubSpot OAuth returned HTTP 503 (temporarily_unavailable).", xerror.PublicDetail(err))
	failed, err := svc.FindBySlug(ctx, org, source)
	require.NoError(t, err)
	require.Equal(t, credentialssvc.CredentialStatusActive, failed.Credential.Status)
	require.False(t, failed.IsActive)
	require.NotNil(t, failed.TestError)
	require.Equal(t, "HubSpot OAuth returned HTTP 503 (temporarily_unavailable).", *failed.TestError)
	require.EqualValues(t, 2, accountReads.Load())

	refreshStatus.Store(http.StatusOK)
	require.NoError(t, svc.TestExistingConnection(ctx, org, source))
	recovered := stack.FindDataSource(t, org, source)
	require.True(t, recovered.IsActive)
	require.Nil(t, recovered.TestError)
	require.EqualValues(t, 3, accountReads.Load())

	elapsed.Add(int64(time.Hour))
	refreshStatus.Store(http.StatusBadRequest)
	require.ErrorIs(t, svc.TestExistingConnection(ctx, org, source), credentialssvc.ErrProviderGrantRevoked)
	revoked, err := svc.FindBySlug(ctx, org, source)
	require.NoError(t, err)
	require.Equal(t, credentialssvc.CredentialStatusRevoked, revoked.Credential.Status)
	require.False(t, revoked.IsActive)
	require.NotNil(t, revoked.TestError)
	require.Equal(t, "Provider grant was revoked", *revoked.TestError)
	require.EqualValues(t, 3, accountReads.Load())

	require.NoError(t, svc.Delete(ctx, org, source, actor))
	_, err = svc.FindBySlug(ctx, org, source)
	require.ErrorIs(t, err, datasourcessvc.ErrDataSourceNotFound)
}
