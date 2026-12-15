package e2e

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	bigqueryoauth "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/bigquery"
	workspaceoauth "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/googleworkspace"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type googleGrantRefreshTransport func(*http.Request) (*http.Response, error)

func (f googleGrantRefreshTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func checkDelegatedGoogleGrantRefresh(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service, providers credentialssvc.ProviderRegistry,
	server *transport.Server, tokens *mcpauthsvc.TokenService, reader, writer, oldWriter, machine string,
	request func(*testing.T, string, string, string, string, int) string, kind model.DataSourceType,
) {
	t.Helper()
	const (
		operation   = "refreshDataSourceProviderGrant"
		tool        = "refresh_data_source_provider_grant"
		tokenURL    = "https://oauth2.googleapis.com/token"
		identityURL = "https://openidconnect.googleapis.com/v1/userinfo"
		account     = "synthetic-bound-account"
		role        = "google-grant-refresh-fixture"
	)
	ctx := t.Context()
	provider := kind.String()
	source := slug.Slug("delegated-" + strings.ReplaceAll(provider, "_", "-") + "-grant")
	path := "/organizations/first/data-sources/" + source.String() + "/provider-grant/refresh"
	args := fmt.Sprintf(`{"path":{"ds_slug":%q}}`, source)
	const identityScope = "https://www.googleapis.com/auth/userinfo.email"
	baseScope := "https://www.googleapis.com/auth/bigquery"
	config := `{"project_id":"saved-project"}`
	oauthConfig := bigqueryoauth.Config{ClientID: "fixture-client", ClientSecret: "fixture-secret", RedirectURI: "https://example.test/return"}
	var adapter credentialssvc.ProviderAdapter
	var err error
	if kind == model.DataSourceTypeGoogleWorkspace {
		baseScope, config = workspace.FileScope, `{"access_mode":"selected_files"}`
		adapter, err = workspaceoauth.New(oauthConfig)
	} else {
		adapter, err = bigqueryoauth.New(oauthConfig)
	}
	require.NoError(t, err)
	providers[provider] = adapter
	t.Cleanup(func() { delete(providers, provider) })
	registry, err := connector.NewRegistry([]string{provider}, map[model.DataSourceType][]connector.ConnectionMethod{
		kind: {{ID: connector.MethodOAuth, Availability: connector.Availability{Code: connector.Available}}},
	})
	require.NoError(t, err)
	server.WithConnectorRegistry(registry)
	t.Cleanup(func() { server.WithConnectorRegistry(nil) })

	exec := func(statement string, parameters ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, parameters...)
		require.NoError(t, err)
	}
	placeholder := source.String() + "-placeholder"
	exec(`WITH credential AS (
    INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES(10,$4,'static_secret',$2::text,'active','synthetic-placeholder'::bytea) RETURNING id
) INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
SELECT 10,id,$1,'Google refresh fixture',$2::text,$3::jsonb,true FROM credential`, source, provider, config, placeholder)
	exec(`INSERT INTO roles(organization_id,slug,name) VALUES(10,$1,'Google grant refresh fixture')`, role)
	exec(`INSERT INTO permissions(resource,action) VALUES('datasources','update') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.organization_id=10 AND r.slug=$1 AND p.resource='datasources' AND p.action='update'`, role)
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT ds.organization_id,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
JOIN roles r ON r.organization_id=ds.organization_id AND r.slug=$1
CROSS JOIN(VALUES(19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id) WHERE ds.organization_id=10 AND ds.slug=$2`, role, source)
	t.Cleanup(func() {
		cleanupCtx := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanupCtx, `DELETE FROM authorization_scoped_grants WHERE role_id=(SELECT id FROM roles WHERE organization_id=10 AND slug=$1)`, role)
		require.NoError(t, err)
		_, err = db.Exec(cleanupCtx, `DELETE FROM roles WHERE organization_id=10 AND slug=$1`, role)
		require.NoError(t, err)
		_, err = db.Exec(cleanupCtx, `DELETE FROM data_sources WHERE organization_id=10 AND slug=$1`, source)
		require.NoError(t, err)
		_, err = db.Exec(cleanupCtx, `DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, placeholder)
		require.NoError(t, err)
	})

	var refreshCalls, identityCalls, providerFailure atomic.Int32
	var revokeWriter, differentAccount, broaderScope, narrowerScope atomic.Bool
	previousTransport := http.DefaultTransport
	http.DefaultTransport = googleGrantRefreshTransport(func(req *http.Request) (*http.Response, error) {
		var body string
		status := http.StatusOK
		switch req.URL.String() {
		case tokenURL:
			defer func() { _ = req.Body.Close() }()
			raw, err := io.ReadAll(io.LimitReader(req.Body, 4096))
			if err != nil {
				return nil, err
			}
			form, err := url.ParseQuery(string(raw))
			if err != nil {
				return nil, err
			}
			switch form.Get("grant_type") {
			case "authorization_code":
				body = fmt.Sprintf(`{"access_token":"synthetic-initial-access","refresh_token":"synthetic-initial-refresh","expires_in":3600,"token_type":"Bearer","scope":%q}`, "openid email "+baseScope)
			case "refresh_token":
				refreshCount := refreshCalls.Add(1)
				if failure := providerFailure.Load(); failure != 0 {
					status = int(failure)
					body = `{"error":"invalid_grant","error_description":"synthetic-private-diagnostic"}`
					break
				}
				if revokeWriter.Load() {
					_, err := db.Exec(req.Context(), `UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(writer))
					if err != nil {
						return nil, err
					}
				}
				emailScope := identityScope
				if refreshCount%2 == 0 {
					emailScope = "email"
				}
				scopes := baseScope + " " + emailScope + " openid"
				if broaderScope.Load() {
					scopes += " https://www.googleapis.com/auth/cloud-platform"
				}
				if narrowerScope.Load() {
					scopes = emailScope + " openid"
				}
				body = fmt.Sprintf(`{"access_token":"synthetic-renewed-access","refresh_token":"synthetic-renewed-refresh","expires_in":3600,"token_type":"Bearer","scope":%q}`, scopes)
			default:
				return nil, fmt.Errorf("unexpected Google grant type")
			}
		case identityURL:
			identityCalls.Add(1)
			subject := account
			if differentAccount.Load() {
				subject = "synthetic-other-account"
			}
			body = fmt.Sprintf(`{"sub":%q,"email":"fixture@example.test","email_verified":true}`, subject)
		default:
			return nil, fmt.Errorf("unexpected Google fixture destination %q", req.URL.Host)
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	t.Cleanup(func() { http.DefaultTransport = previousTransport })

	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindDataSource, OrgSlug: "first", DataSourceSlug: source}
	params := credentialssvc.StartOAuthInstallParams{Actor: model.UserEventActor("member"), Owner: owner, Provider: provider, Intent: credentialssvc.OAuthInstallIntentRotate}
	if kind == model.DataSourceTypeGoogleWorkspace {
		params.AccessMode = workspace.SelectedFiles
	} else {
		params.IncludeWriteScopes = true
	}
	install, err := credentials.StartOAuthInstall(ctx, params)
	require.NoError(t, err)
	install = datasourcee2e.AcceptWorkspaceReview(ctx, t, db, credentials, owner, params.Actor, install)
	consent := func(context.Context, credentialssvc.CredentialInstall, credentialssvc.OAuthTokenSet) error {
		return nil
	}
	_, err = credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Actor: model.UserEventActor("member"), Provider: provider, State: install.State, Code: "fixture-code", ValidateWorkspace: consent, FinalizeWorkspace: consent})
	require.NoError(t, err)
	identityCalls.Store(0)

	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	request(t, http.MethodPost, path, reader, "", http.StatusForbidden)
	// Use the original consent fingerprint for GitLab and HubSpot to verify it does not grant renewal for Google.
	priorPayload := strings.Join([]string{string(authorization.SourceDelegatedUser), operation, "tenant", "POST /organizations/:slug/data-sources/:ds_slug/provider-grant/refresh", "datasources:update=datasources", "provider_effects=gitlab|hubspot"}, "\n")
	priorScope := fmt.Sprintf("%s:%x", operation, sha256.Sum256([]byte(priorPayload)))
	currentScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
	require.NotEqual(t, currentScope, priorScope)
	exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys=array_append(array_remove(g.operation_scope_keys,$1),$2)
FROM mcp_oauth_credentials c WHERE c.grant_id=g.grant_id AND c.credential_hash=$3`, currentScope, priorScope, oauthflow.HashState(oldWriter))
	requireMCPErrorCode(t, modern(oldWriter, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.Zero(t, refreshCalls.Load())
	require.Zero(t, identityCalls.Load())
	for _, result := range []string{
		request(t, http.MethodPost, path, writer, "", http.StatusOK),
		mcpStructuredResult(t, modern(writer, tool, args, http.StatusOK)),
		mcpStructuredResult(t, legacy(machine, tool, args, http.StatusOK)),
	} {
		require.Contains(t, result, account)
		require.NotContains(t, result, "synthetic-renewed")
	}
	require.EqualValues(t, 3, refreshCalls.Load())
	require.EqualValues(t, 3, identityCalls.Load())
	storedRevision := func() time.Time {
		t.Helper()
		var revision time.Time
		require.NoError(t, db.QueryRow(ctx, `SELECT g.updated_at FROM credential_oauth_grants g JOIN data_sources ds ON ds.credential_id=g.credential_id
WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&revision))
		return revision
	}
	before := storedRevision()
	for _, invalid := range []struct {
		name string
		flag *atomic.Bool
	}{
		{"changed account", &differentAccount},
		{"broader scope", &broaderScope},
		{"narrower scope", &narrowerScope},
	} {
		t.Run(invalid.name, func(t *testing.T) {
			invalid.flag.Store(true)
			defer invalid.flag.Store(false)
			const code = "GOOGLE_GRANT_RECONNECT_REQUIRED"
			callModern := newMCPFixtureCall(t, server, tokens)
			callLegacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
			require.Contains(t, request(t, http.MethodPost, path, writer, "", http.StatusUnprocessableEntity), code)
			requireMCPErrorCode(t, callModern(writer, tool, args, http.StatusOK), code)
			requireMCPErrorCode(t, callLegacy(machine, tool, args, http.StatusOK), code)
			require.Equal(t, before, storedRevision())
		})
	}
	storedStatus := func() string {
		t.Helper()
		var status string
		require.NoError(t, db.QueryRow(ctx, `SELECT c.status FROM credentials c JOIN data_sources ds ON ds.credential_id=c.id
WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&status))
		return status
	}
	providerFailure.Store(http.StatusServiceUnavailable)
	outage := request(t, http.MethodPost, path, writer, "", http.StatusUnprocessableEntity)
	require.Contains(t, outage, "PROVIDER_REFRESH_UNAVAILABLE")
	require.NotContains(t, outage, "synthetic-private-diagnostic")
	requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "PROVIDER_REFRESH_UNAVAILABLE")
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "PROVIDER_REFRESH_UNAVAILABLE")
	require.Equal(t, "active", storedStatus())
	require.Equal(t, before, storedRevision())
	providerFailure.Store(0)

	identityBefore := identityCalls.Load()
	revokeWriter.Store(true)
	requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.Equal(t, identityBefore, identityCalls.Load(), "revocation at the token response must prevent userinfo dispatch")
	require.Equal(t, before, storedRevision(), "a partially verified refresh must not replace the saved grant")

	providerFailure.Store(http.StatusBadRequest)
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "PROVIDER_GRANT_REVOKED")
	require.Equal(t, "revoked", storedStatus())
	require.Equal(t, identityBefore, identityCalls.Load())
}
