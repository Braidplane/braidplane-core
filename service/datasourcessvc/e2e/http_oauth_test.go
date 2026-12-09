package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHTTPOAuthPublicSetupConnectReplaceAndStaticFallback(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	var tokenCalls, healthCalls atomic.Int32
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/token":
			issued := tokenCalls.Add(1)
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			assert.NoError(t, r.ParseForm())
			_, secret, ok := r.BasicAuth()
			assert.True(t, ok)
			assert.Equal(t, "customer-secret", secret)
			lifetime := 3600
			if r.Form.Get("grant_type") == "client_credentials" {
				lifetime = 2
			}
			_, _ = fmt.Fprintf(w, `{"access_token":"provider-token-%d","refresh_token":"provider-refresh","token_type":"Bearer","expires_in":%d,"scope":"read"}`, issued, lifetime)
		case "/v1/health":
			healthCalls.Add(1)
			assert.Contains(t, []string{fmt.Sprintf("Bearer provider-token-%d", tokenCalls.Load()), "Bearer static-token"}, r.Header.Get("Authorization"))
			_, _ = fmt.Fprint(w, `{"ok":true}`)
		default:
			t.Errorf("unexpected provider path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer provider.Close()
	previous := http.DefaultTransport
	http.DefaultTransport = provider.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = previous })
	pool := e2edb.OpenPostgresPool(t, "HTTP OAuth public data-source lifecycle")
	org := datasourcee2e.UniqueSlug(t, "http-oauth-org")
	other := datasourcee2e.UniqueSlug(t, "http-oauth-other-org")
	datasourcee2e.SeedOrganization(t, pool, org)
	datasourcee2e.SeedOrganization(t, pool, other)
	stack := datasourcee2e.NewStack(t, pool)
	cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": []byte("0123456789abcdef0123456789abcdef")}, []byte("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	now := time.Now()
	credentials, err := credentialssvc.New(stack.Txm, repocredentials.New(), cipher, nil, testutil.FakeClock{NowFn: func() time.Time { return now }}, true)
	require.NoError(t, err)
	svc, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, credentials, datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission, connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), eventtest.NewProducer(nil), datasourcee2e.SchemaImportProducerStub{}, datasourcessvc.ServiceConfig{HTTPOAuthRedirectURI: "https://api.example/provider-connectors/http/callback", CustomerConfigPolicy: datasourcessvc.CustomerConfigPolicy{AllowPrivateDataSourceHosts: true, AllowPlaintextConnectors: true}})
	require.NoError(t, err)
	for _, grant := range []string{"client_credentials", "authorization_code"} {
		t.Run(grant, func(t *testing.T) {
			source := datasourcee2e.UniqueSlug(t, "http-oauth-source")
			config, err := json.Marshal(map[string]any{"base_url": provider.URL + "/v1", "health_path": "health", "allow_private_hosts": true})
			require.NoError(t, err)
			app := map[string]any{"issuer": provider.URL, "authorization_endpoint": provider.URL + "/authorize", "token_endpoint": provider.URL + "/token", "client_id": "customer-app", "client_secret": "customer-secret", "grant_type": grant, "scopes": []string{"read"}}
			input := map[string]any{"oauth": app}
			beforeTokens, beforeHealth := tokenCalls.Load(), healthCalls.Load()
			created, err := svc.Create(t.Context(), org, model.ExternalEventActor(), &datasourcessvc.CreateParams{Name: "HTTP OAuth", Slug: source, Type: model.DataSourceTypeHTTP, ConfigJSON: config, Credentials: input, ReadOnly: true})
			require.NoError(t, err)
			require.False(t, created.IsActive)
			require.Equal(t, credentialssvc.CredentialStatusPending, created.Credential.Status)
			require.Equal(t, beforeTokens, tokenCalls.Load())
			require.Equal(t, beforeHealth, healthCalls.Load())
			_, err = svc.ConnectHTTPOAuth(t.Context(), other, source, model.ExternalEventActor(), false)
			require.Error(t, err)
			connect := func() {
				result, err := svc.ConnectHTTPOAuth(t.Context(), org, source, model.ExternalEventActor(), false)
				require.NoError(t, err)
				if grant == "authorization_code" {
					require.NotNil(t, result.Install)
					authURL, err := url.Parse(result.Install.AuthorizationURL)
					require.NoError(t, err)
					require.NotEmpty(t, authURL.Query().Get("code_challenge"))
					require.Equal(t, "S256", authURL.Query().Get("code_challenge_method"))
					_, err = svc.CompleteProviderOAuthCallback(t.Context(), credentialssvc.CompleteOAuthCallbackParams{Provider: "http", State: authURL.Query().Get("state"), Code: "provider-code", Issuer: provider.URL, Actor: model.ExternalEventActor()})
					require.NoError(t, err)
				} else {
					require.Nil(t, result.Install)
					require.True(t, result.DataSource.IsActive)
				}
			}
			connect()
			require.Equal(t, beforeTokens+1, tokenCalls.Load())
			require.Equal(t, beforeHealth+1, healthCalls.Load())
			if grant == "client_credentials" {
				expired, err := pool.Exec(t.Context(), `UPDATE credential_oauth_grants g
					SET access_token_expires_at = $3
					FROM data_sources ds JOIN organizations o ON o.id = ds.organization_id
					WHERE o.slug = $1 AND ds.slug = $2 AND g.credential_id = ds.credential_id`, org, source, now.Add(-time.Second))
				require.NoError(t, err)
				require.EqualValues(t, 1, expired.RowsAffected())
				require.NoError(t, svc.TestExistingConnection(t.Context(), org, source))
				require.Equal(t, beforeTokens+2, tokenCalls.Load())
				require.Equal(t, beforeHealth+2, healthCalls.Load())
			}
			active, err := svc.FindBySlug(t.Context(), org, source)
			require.NoError(t, err)
			require.True(t, active.IsActive)
			old := active.Credential.Slug
			replaced, err := svc.UpdateCredentials(t.Context(), org, source, model.ExternalEventActor(), &datasourcessvc.UpdateCredentialsParams{Credentials: input})
			require.NoError(t, err)
			require.False(t, replaced.IsActive)
			require.Equal(t, credentialssvc.CredentialStatusPending, replaced.Credential.Status)
			require.NotEqual(t, old, replaced.Credential.Slug)
			datasourcee2e.AssertStoredCredentialState(t, pool, org, old, "rotated", 0)
			connect()
			// Static HTTP authentication remains a supported replacement and retires the OAuth grant.
			static, err := svc.UpdateCredentials(t.Context(), org, source, model.ExternalEventActor(), &datasourcessvc.UpdateCredentialsParams{Credentials: map[string]any{"bearer_token": "static-token"}})
			require.NoError(t, err)
			require.True(t, static.IsActive)
			require.Equal(t, credentialssvc.CredentialKindStaticSecret, static.Credential.Kind)
			_, err = svc.ConnectHTTPOAuth(t.Context(), org, source, model.ExternalEventActor(), false)
			require.Error(t, err)
		})
	}
}
