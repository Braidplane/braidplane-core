package e2e

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpoauth"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkDelegatedHTTPOAuthGrantRefresh(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service,
	server *transport.Server, tokens *mcpauthsvc.TokenService, writer, oldWriter, machine string,
	request func(*testing.T, string, string, string, string, int) string, grantType string,
) {
	t.Helper()
	const (
		tool            = "refresh_data_source_provider_grant"
		operation       = "refreshDataSourceProviderGrant"
		providerAddress = "http-oauth-provider.example.test"
		providerURL     = "https://" + providerAddress
		destination     = "https://http-data.example.test/v1"
	)
	ctx := t.Context()
	source := slug.Slug("delegated-http-refresh-" + strings.ReplaceAll(grantType, "_", "-"))
	role := source.String()
	path := "/organizations/first/data-sources/" + source.String() + "/provider-grant/refresh"
	args := fmt.Sprintf(`{"path":{"ds_slug":%q}}`, source)
	registry, err := connector.NewRegistry([]string{"http"}, map[model.DataSourceType][]connector.ConnectionMethod{
		model.DataSourceTypeHTTP: {{ID: connector.MethodCredentials, Availability: connector.Availability{Code: connector.Available}}},
	})
	require.NoError(t, err)
	server.WithConnectorRegistry(registry)
	exec := func(statement string, parameters ...any) {
		t.Helper()
		_, err := db.Exec(context.WithoutCancel(ctx), statement, parameters...)
		require.NoError(t, err)
	}
	placeholder := source.String() + "-placeholder"
	t.Cleanup(func() {
		server.WithConnectorRegistry(nil)
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=(SELECT id FROM roles WHERE organization_id=10 AND slug=$1)`, role)
		exec(`DELETE FROM roles WHERE organization_id=10 AND slug=$1`, role)
		exec(`DELETE FROM data_sources WHERE organization_id=10 AND slug=$1`, source)
		exec(`DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, placeholder)
	})
	exec(`WITH credential AS (
    INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES(10,$2,'static_secret','http','active','synthetic-placeholder'::bytea) RETURNING id
) INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
SELECT 10,id,$1,'HTTP refresh fixture','http',jsonb_build_object('base_url',$3::text),true FROM credential`, source, placeholder, destination)
	exec(`INSERT INTO roles(organization_id,slug,name) VALUES(10,$1,'HTTP refresh fixture')`, role)
	exec(`INSERT INTO permissions(resource,action) VALUES('datasources','update') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.organization_id=10 AND r.slug=$1 AND p.resource='datasources' AND p.action='update'`, role)
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT ds.organization_id,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
JOIN roles r ON r.organization_id=ds.organization_id AND r.slug=$1
CROSS JOIN(VALUES(19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id) WHERE ds.organization_id=10 AND ds.slug=$2`, role, source)

	var calls, response atomic.Int32
	synthetic := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := calls.Add(1)
		user, secret, ok := r.BasicAuth()
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		if err := r.ParseForm(); err != nil || r.URL.Path != "/token" || r.Host != providerAddress || !ok || user != "fixture-client" || secret != "synthetic-http-client-secret" {
			t.Error("renewal did not use the saved issuer endpoint and app")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		grant := r.Form.Get("grant_type")
		wantGrant, wantScope := grantType, "read"
		if count == 1 && grantType == "authorization_code" {
			wantScope = ""
		}
		if count > 1 {
			wantScope = "read records"
			if grantType == "authorization_code" {
				wantGrant = "refresh_token"
				if r.Form.Get("refresh_token") != "synthetic-http-refresh" {
					t.Error("renewal did not use the saved refresh token")
				}
			}
		}
		if grant != wantGrant || r.Form.Get("scope") != wantScope {
			t.Errorf("unexpected renewal type/scope: %q, %q", grant, r.Form.Get("scope"))
		}
		w.Header().Set("Content-Type", "application/json")
		switch response.Load() {
		case 1:
			_, _ = fmt.Fprint(w, `{"access_token":"synthetic-http-access","token_type":"Bearer","expires_in":3600,"scope":"records read write"}`)
		case 2:
			_, _ = fmt.Fprint(w, `{"access_token":"synthetic-http-access","token_type":"Bearer","expires_in":3600,"scope":"records"}`)
		case 3:
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, `{"error":"invalid_grant","error_description":"private-fixture-diagnostic"}`)
		default:
			if count == 1 {
				_, _ = fmt.Fprint(w, `{"access_token":"synthetic-http-access","refresh_token":"synthetic-http-refresh","token_type":"Bearer","expires_in":3600,"scope":"read records"}`)
				return
			}
			_, _ = fmt.Fprint(w, `{"access_token":"synthetic-http-access","token_type":"Bearer","expires_in":3600}`)
		}
	}))
	t.Cleanup(synthetic.Close)
	previous := http.DefaultTransport
	testTransport := previous.(*http.Transport).Clone()
	trust := synthetic.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	trust.MinVersion = tls.VersionTLS12
	testTransport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != providerAddress+":443" {
			return nil, fmt.Errorf("unexpected synthetic OAuth peer")
		}
		dialer := tls.Dialer{Config: trust}
		return dialer.DialContext(ctx, network, synthetic.Listener.Addr().String())
	}
	http.DefaultTransport = testTransport
	t.Cleanup(func() { http.DefaultTransport = previous })

	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindDataSource, OrgSlug: "first", DataSourceSlug: source}
	app := credentialssvc.HTTPOAuthApp{Config: httpoauth.Config{Issuer: providerURL, AuthorizationEndpoint: providerURL + "/authorize", TokenEndpoint: providerURL + "/token", ClientID: "fixture-client", GrantType: grantType, Scopes: []string{"read"}}, ClientSecret: "synthetic-http-client-secret", RedirectURI: "https://example.test/return", Destination: destination}
	require.NoError(t, credentials.ConfigureHTTPOAuthApp(ctx, credentialssvc.ConfigureHTTPOAuthAppParams{Owner: owner, App: app}))
	if grantType == "client_credentials" {
		_, err = credentials.ConnectHTTPOAuthClientCredentials(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: owner})
	} else {
		install, installErr := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Actor: model.UserEventActor("member"), Provider: "http", Intent: credentialssvc.OAuthInstallIntentRotate})
		require.NoError(t, installErr)
		_, err = credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Actor: model.UserEventActor("member"), Provider: "http", State: install.State, Code: "fixture-code", Issuer: providerURL})
	}
	require.NoError(t, err)
	require.EqualValues(t, 1, calls.Load())
	app.Config.TokenEndpoint = "https://unexpected-oauth.example.test/token"
	app.ClientSecret = "synthetic-replacement-secret"
	require.NoError(t, credentials.ConfigureHTTPOAuthApp(ctx, credentialssvc.ConfigureHTTPOAuthAppParams{Owner: owner, App: app}))

	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	priorPayload := strings.Join([]string{string(authorization.SourceDelegatedUser), operation, "tenant", "POST /organizations/:slug/data-sources/:ds_slug/provider-grant/refresh", "datasources:update=datasources", "provider_effects=bigquery|gitlab|google_workspace|hubspot|stripe"}, "\n")
	priorScope := fmt.Sprintf("%s:%x", operation, sha256.Sum256([]byte(priorPayload)))
	currentScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
	require.NotEqual(t, currentScope, priorScope)
	exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys=array_append(array_remove(g.operation_scope_keys,$1),$2)
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$3`, currentScope, priorScope, oauthflow.HashState(oldWriter))
	requireMCPErrorCode(t, modern(oldWriter, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.EqualValues(t, 1, calls.Load())
	for _, result := range []string{
		request(t, http.MethodPost, path, writer, "", http.StatusOK),
		mcpStructuredResult(t, modern(writer, tool, args, http.StatusOK)),
		mcpStructuredResult(t, legacy(machine, tool, args, http.StatusOK)),
	} {
		require.Contains(t, result, "records")
		require.NotContains(t, result, "synthetic-http-")
		require.NotContains(t, result, providerAddress)
	}
	storedGrant := func() (time.Time, string) {
		t.Helper()
		var revision time.Time
		var status string
		require.NoError(t, db.QueryRow(ctx, `SELECT g.updated_at,c.status FROM credential_oauth_grants g JOIN credentials c ON g.credential_id=c.id
JOIN data_sources ds ON ds.credential_id=c.id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&revision, &status))
		return revision, status
	}
	before, _ := storedGrant()
	response.Store(1)
	requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "HTTP_GRANT_RECONNECT_REQUIRED")
	response.Store(2)
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "HTTP_GRANT_RECONNECT_REQUIRED")
	response.Store(3)
	outage := request(t, http.MethodPost, path, writer, "", http.StatusUnprocessableEntity)
	require.Contains(t, outage, "PROVIDER_REFRESH_UNAVAILABLE")
	require.NotContains(t, outage, "private-fixture-diagnostic")
	count := calls.Load()
	exec(`UPDATE data_sources SET config=jsonb_build_object('base_url','https://other.example.test') WHERE organization_id=10 AND slug=$1`, source)
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "HTTP_GRANT_RECONNECT_REQUIRED")
	current, status := storedGrant()
	require.Equal(t, before, current)
	require.Equal(t, "active", status)
	require.Equal(t, count, calls.Load())
}
