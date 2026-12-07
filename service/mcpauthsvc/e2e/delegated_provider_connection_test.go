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

func checkGitHubAppDisconnect(t *testing.T, db *pgxpool.Pool, reader, writer, machine, nativeKey string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	const (
		tool = "disconnect_organization_github_app_connection"
		path = "/organizations/first/github-app-connection"
	)
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO github_app_installations(organization_id, installation_id, account_id, account_login, account_type, repository_selection)
VALUES (10, 3681, 3682, 'synthetic-first', 'Organization', 'selected'),
       (20, 3683, 3684, 'synthetic-second', 'Organization', 'selected');
INSERT INTO roles (id,organization_id,name,slug) VALUES (3681,10,'GitHub connection writer','github-connection-writer');
INSERT INTO permissions (resource,action) VALUES ('organizations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3681,id FROM permissions WHERE resource='organizations' AND action='update';
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=3681;
DELETE FROM github_app_installations WHERE installation_id IN (3681,3683);
DELETE FROM events WHERE organization_id=10 AND entity_slug='first' AND metadata->>'change'='disconnected';`)
		require.NoError(t, err)
	})
	state := func(local, foreign bool) {
		t.Helper()
		var localDisconnected, foreignDisconnected bool
		require.NoError(t, db.QueryRow(t.Context(), `SELECT (SELECT deleted_at IS NOT NULL FROM github_app_installations WHERE installation_id=3681),
 (SELECT deleted_at IS NOT NULL FROM github_app_installations WHERE installation_id=3683)`).Scan(&localDisconnected, &foreignDisconnected))
		require.Equal(t, local, localDisconnected)
		require.Equal(t, foreign, foreignDisconnected)
	}
	requireMCPErrorCode(t, modern(writer, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,3681,'organization','organizations',10),(10,NULL,15,3681,'organization','organizations',10)`)
	request(t, http.MethodDelete, path, reader, "", http.StatusForbidden)
	request(t, http.MethodDelete, path, machine, "", http.StatusForbidden)
	request(t, http.MethodDelete, path, nativeKey, "", http.StatusUnauthorized)
	request(t, http.MethodDelete, "/organizations/second/github-app-connection", writer, "", http.StatusUnauthorized)
	requireMCPErrorCode(t, modern(reader, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(machine, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(writer, tool, `{"path":{"slug":"second"}}`, http.StatusOK), "VALIDATION_FAILED")
	state(false, false)

	for _, call := range []mcpFixtureCall{modern, legacy} {
		require.JSONEq(t, `{}`, mcpStructuredResult(t, call(writer, tool, `{}`, http.StatusOK)))
		state(true, false)
		exec(`UPDATE github_app_installations SET deleted_at=NULL WHERE installation_id=3681`)
	}
	request(t, http.MethodDelete, path, writer, "", http.StatusNoContent)
	state(true, false)
	request(t, http.MethodDelete, path, writer, "", http.StatusNotFound)
	var userEvents, allEvents int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE actor_type='user' AND actor_slug='member'), count(*)
FROM events WHERE organization_id=10 AND entity_slug='first' AND event_class='security_audit' AND metadata->>'change'='disconnected'`).Scan(&userEvents, &allEvents))
	require.Equal(t, 3, userEvents)
	require.Equal(t, userEvents, allEvents)
}
