package e2e

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

const stripeFixtureAccount = "acct_synthetic_stripe"

// The Stripe package tests the fixed HTTP endpoint and mode-specific response validation.
// This adapter substitutes the exchange so the shared Core admission and storage paths run against PostgreSQL.
type stripeRefreshFixture struct {
	mode            string
	beforeDispatch  func(context.Context) error
	calls, response atomic.Int32
}

func (f *stripeRefreshFixture) SupportsGuardedStripeRefresh(mode string) bool { return mode == f.mode }
func (*stripeRefreshFixture) OAuthScopePlan() credentialssvc.OAuthScopePlan {
	return credentialssvc.OAuthScopePlan{Required: []string{stripeoauth.Scope}}
}

func (*stripeRefreshFixture) AuthorizationURL(context.Context, credentialssvc.AuthorizationURLParams) (string, error) {
	return "https://example.test/stripe", nil
}

func (*stripeRefreshFixture) ExchangeCode(context.Context, credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	return stripeRefreshTokenSet(stripeFixtureAccount), nil
}

func (*stripeRefreshFixture) Revoke(context.Context, credentialssvc.RevokeProviderGrantParams) error {
	return nil
}

func (f *stripeRefreshFixture) Refresh(ctx context.Context, _ credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	if err := f.beforeDispatch(ctx); err != nil {
		return credentialssvc.OAuthTokenSet{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return credentialssvc.OAuthTokenSet{}, err
	}
	f.calls.Add(1)
	switch f.response.Load() {
	case 1:
		return stripeRefreshTokenSet("acct_synthetic_other"), nil
	case 2:
		return credentialssvc.OAuthTokenSet{}, stripeoauth.ErrGrantMismatch
	default:
		return stripeRefreshTokenSet(stripeFixtureAccount), nil
	}
}

func stripeRefreshTokenSet(account string) credentialssvc.OAuthTokenSet {
	return credentialssvc.OAuthTokenSet{
		AccessToken: "synthetic-stripe-access", RefreshToken: "synthetic-stripe-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{stripeoauth.Scope}, Account: credentialssvc.ProviderAccount{ID: account},
	}
}

func checkDelegatedStripeGrantRefresh(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service, providers credentialssvc.ProviderRegistry,
	server *transport.Server, tokens *mcpauthsvc.TokenService, reader, writer, machine string,
	request func(*testing.T, string, string, string, string, int) string, mode string,
) {
	t.Helper()
	const tool = "refresh_data_source_provider_grant"
	ctx := t.Context()
	source := slug.Slug("delegated-stripe-refresh-" + mode)
	provider := "stripe_" + mode
	role := source.String()
	path := "/organizations/first/data-sources/" + source.String() + "/provider-grant/refresh"
	args := fmt.Sprintf(`{"path":{"ds_slug":%q}}`, source)
	otherMode := "live"
	if mode == "live" {
		otherMode = "test"
	}
	otherProvider := "stripe_" + otherMode
	otherAdapter := &stripeRefreshFixture{mode: otherMode, beforeDispatch: func(context.Context) error { return nil }}
	var revokeWriter, switchMode atomic.Bool
	adapter := &stripeRefreshFixture{mode: mode, beforeDispatch: func(ctx context.Context) error {
		if revokeWriter.Load() {
			_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(writer))
			return err
		}
		if switchMode.Load() {
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('mode',$2::text) WHERE organization_id=10 AND slug=$1`, source, otherMode)
			return err
		}
		return nil
	}}
	providers[provider], providers[otherProvider] = adapter, otherAdapter
	registry, err := connector.NewRegistry([]string{"stripe"}, map[model.DataSourceType][]connector.ConnectionMethod{
		model.DataSourceTypeStripe: {{ID: connector.MethodOAuth, Availability: connector.Availability{Code: connector.Available}}},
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
		delete(providers, provider)
		delete(providers, otherProvider)
		server.WithConnectorRegistry(nil)
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=(SELECT id FROM roles WHERE organization_id=10 AND slug=$1)`, role)
		exec(`DELETE FROM roles WHERE organization_id=10 AND slug=$1`, role)
		exec(`DELETE FROM data_sources WHERE organization_id=10 AND slug=$1`, source)
		exec(`DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, placeholder)
	})
	exec(`WITH credential AS (
    INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES(10,$2,'static_secret','stripe','active','synthetic-placeholder'::bytea) RETURNING id
) INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active,read_only)
SELECT 10,id,$1,'Stripe refresh fixture','stripe',jsonb_build_object('mode',$3::text),true,true FROM credential`, source, placeholder, mode)
	exec(`INSERT INTO roles(organization_id,slug,name) VALUES(10,$1,'Stripe refresh fixture')`, role)
	exec(`INSERT INTO permissions(resource,action) VALUES('datasources','update') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.organization_id=10 AND r.slug=$1 AND p.resource='datasources' AND p.action='update'`, role)
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT ds.organization_id,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
JOIN roles r ON r.organization_id=ds.organization_id AND r.slug=$1
CROSS JOIN(VALUES(19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id) WHERE ds.organization_id=10 AND ds.slug=$2`, role, source)
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindDataSource, OrgSlug: "first", DataSourceSlug: source}
	install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: provider, Intent: credentialssvc.OAuthInstallIntentRotate})
	require.NoError(t, err)
	_, err = credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: provider, State: install.State, Code: "fixture-code"})
	require.NoError(t, err)
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	request(t, http.MethodPost, path, reader, "", http.StatusForbidden)
	require.EqualValues(t, 0, adapter.calls.Load())
	for _, result := range []string{
		request(t, http.MethodPost, path, writer, "", http.StatusOK),
		mcpStructuredResult(t, modern(writer, tool, args, http.StatusOK)),
		mcpStructuredResult(t, legacy(machine, tool, args, http.StatusOK)),
	} {
		require.Contains(t, result, stripeFixtureAccount)
		require.NotContains(t, result, "synthetic-stripe-access")
		require.NotContains(t, result, "synthetic-stripe-refresh")
	}
	storedRevision := func() time.Time {
		t.Helper()
		var revision time.Time
		require.NoError(t, db.QueryRow(ctx, `SELECT g.updated_at FROM credential_oauth_grants g JOIN data_sources ds ON ds.credential_id=g.credential_id
WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&revision))
		return revision
	}
	before := storedRevision()
	adapter.response.Store(1)
	requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "STRIPE_GRANT_RECONNECT_REQUIRED")
	adapter.response.Store(2)
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "STRIPE_GRANT_RECONNECT_REQUIRED")
	require.Contains(t, request(t, http.MethodPost, path, writer, "", http.StatusUnprocessableEntity), "STRIPE_GRANT_RECONNECT_REQUIRED")
	require.Equal(t, before, storedRevision())

	revokeWriter.Store(true)
	requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	revokeWriter.Store(false)
	switchMode.Store(true)
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	switchMode.Store(false)
	denied := request(t, http.MethodPost, path, machine, "", http.StatusBadRequest)
	require.Contains(t, denied, "CONNECTOR_UNAVAILABLE")
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	require.EqualValues(t, 6, adapter.calls.Load())
	require.Zero(t, otherAdapter.calls.Load())
	require.Equal(t, before, storedRevision())
}
