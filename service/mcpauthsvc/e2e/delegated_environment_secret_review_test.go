package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkEnvironmentSecretReview(t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService, writer, machine, readOnly string,
	rest func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	_, err := db.Exec(t.Context(), `
INSERT INTO environments (id,organization_id,slug,name,protected) VALUES
  (18530,10,'secret-review-fixture','Local review target',true),
  (18531,20,'secret-review-fixture','Foreign review target',true);
INSERT INTO roles (id,organization_id,name,slug) VALUES (18530,10,'Review secret writer','review-secret-writer');
INSERT INTO permissions (resource,action) VALUES ('environments','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 18530,id FROM permissions WHERE resource='environments' AND action='update';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
  VALUES (10,19,NULL,18530,'resource','environments',18530),(10,NULL,15,18530,'resource','environments',18530);
`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=18530; DELETE FROM environments WHERE id IN (18530,18531)`)
		require.NoError(t, err)
	})
	const (
		tool    = "prepare_environment_secret"
		args    = `{"path":{"environment_slug":"secret-review-fixture","environment_secret_key":"API_TOKEN"}}`
		path    = "/environments/secret-review-fixture/secrets/API_TOKEN"
		route   = "/organizations/first" + path + "/review"
		receipt = `{"review_url":"https://api.example.test/orgs/first/environments/secret-review-fixture/secrets/API_TOKEN/review","protected":true}`
	)
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	requireMCPErrorCode(t, modern(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(writer, tool, `{"path":{"environment_slug":"secret-review-fixture","environment_secret_key":"API_TOKEN"},"body":{"value":"synthetic-secret"}}`, http.StatusOK), "VALIDATION_FAILED")
	require.JSONEq(t, receipt, mcpStructuredResult(t, modern(writer, tool, args, http.StatusOK)))
	require.JSONEq(t, receipt, mcpStructuredResult(t, legacy(machine, tool, args, http.StatusOK)))
	require.JSONEq(t, receipt, rest(t, http.MethodGet, route, writer, "", http.StatusOK))
	rest(t, http.MethodGet, "/organizations/second"+path+"/review", writer, "", http.StatusUnauthorized)
	rest(t, http.MethodPut, "/organizations/first"+path, writer, `{"value":"synthetic-secret","protected_environment_confirmation":"secret-review-fixture"}`, http.StatusForbidden)
	var count int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM environment_secrets WHERE environment_id IN (18530,18531)`).Scan(&count))
	require.Zero(t, count)
}
