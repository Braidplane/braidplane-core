package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkOrganizationConnectionReads(t *testing.T, db *pgxpool.Pool, user, machine, nativeKey string, request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall) {
	t.Helper()
	connections := []struct{ path, tool, marker string }{
		{"/github-app-connection", "get_organization_github_app_connection", `"full_name":"synthetic/retained"`},
		{"/gitlab-connection", "get_organization_gitlab_connection", `"provider":"gitlab"`},
	}
	for _, connection := range connections {
		request(t, http.MethodGet, "/organizations/first"+connection.path, user, "", http.StatusNoContent)
		require.JSONEq(t, `{}`, mcpStructuredResult(t, modern(user, connection.tool, `{}`, http.StatusOK)))
		require.JSONEq(t, `{}`, mcpStructuredResult(t, legacy(user, connection.tool, `{}`, http.StatusOK)))
	}
	_, err := db.Exec(t.Context(), `
WITH installation AS (
  INSERT INTO github_app_installations(organization_id, installation_id, account_id, account_login, account_type, repository_selection)
  VALUES (10, 3671, 3672, 'synthetic', 'Organization', 'selected') RETURNING id
)
INSERT INTO github_app_repositories(organization_id, installation_id, repository_id, full_name, owner_login, name)
SELECT 10, id, 3673, 'synthetic/retained', 'synthetic', 'retained' FROM installation;
WITH credential AS (
  INSERT INTO credentials(organization_id, slug, kind, status, failure_code, failure_message)
  VALUES (10, 'synthetic-gitlab', 'oauth2_grant', 'active', 'synthetic_provider_failure', 'synthetic provider diagnostic') RETURNING id
), connection AS (
  INSERT INTO organization_gitlab_connections(organization_id, credential_id) SELECT 10, id FROM credential
)
INSERT INTO credential_oauth_grants(credential_id, provider, encrypted_token_set, scopes)
SELECT id, 'gitlab', convert_to('synthetic encrypted bytes', 'UTF8'), ARRAY['read_api'] FROM credential;
`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM github_app_repositories WHERE organization_id=10 AND repository_id=3673;
DELETE FROM github_app_installations WHERE organization_id=10 AND installation_id=3671;
DELETE FROM organization_gitlab_connections WHERE organization_id=10;
DELETE FROM credentials WHERE organization_id=10 AND slug='synthetic-gitlab';`)
		require.NoError(t, err)
	})
	for _, connection := range connections {
		first := "/organizations/first" + connection.path
		request(t, http.MethodGet, "/organizations/second"+connection.path, user, "", http.StatusUnauthorized)
		request(t, http.MethodGet, first, machine, "", http.StatusForbidden)
		modern(nativeKey, connection.tool, `{}`, http.StatusUnauthorized)
		requireMCPErrorCode(t, modern(machine, connection.tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
		response := request(t, http.MethodGet, first, user, "", http.StatusOK)
		require.Contains(t, response, connection.marker)
		require.JSONEq(t, response, mcpStructuredResult(t, modern(user, connection.tool, `{}`, http.StatusOK)))
		require.JSONEq(t, response, mcpStructuredResult(t, legacy(user, connection.tool, `{}`, http.StatusOK)))
		require.NotContains(t, response, "synthetic_provider_failure")
		require.NotContains(t, response, "synthetic provider diagnostic")
		require.NotContains(t, response, "synthetic encrypted bytes")
	}
}
