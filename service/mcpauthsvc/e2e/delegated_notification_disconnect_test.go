package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkNotificationDisconnect(t *testing.T, db *pgxpool.Pool, reader, user, machine string,
	request func(*testing.T, string, string, string, string, int) string, current, legacy mcpFixtureCall,
) {
	t.Helper()
	const tool = "disconnect_notification_connection"
	const first, second = "/organizations/first/notification-connections/", "/organizations/second/notification-connections/"
	const userConnection, machineConnection, sibling = "disconnect-user", "disconnect-machine", "disconnect-sibling"
	args := func(connection string) string {
		return `{"path":{"notification_connection_slug":"` + connection + `"}}`
	}
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO credentials (id, organization_id, slug, kind, status) VALUES
    (1840,10,'disconnect-user','oauth2_grant','active'),(1841,10,'disconnect-machine','oauth2_grant','active'),
    (1842,10,'disconnect-sibling','oauth2_grant','active'),(1843,20,'disconnect-user','oauth2_grant','active');
INSERT INTO credential_oauth_grants (credential_id, provider, encrypted_token_set, account)
    SELECT id, 'slack', 'unreadable-token-material'::bytea, '{"id":"test-workspace","token":"private-account-material"}'
    FROM credentials WHERE id BETWEEN 1840 AND 1843;
INSERT INTO notification_connections (id, organization_id, slug, name, provider, credential_id)
    SELECT id, organization_id, slug, slug, 'slack', id FROM credentials WHERE id BETWEEN 1840 AND 1843;
INSERT INTO roles (id, organization_id, name, slug) VALUES (1840,10,'Slack disconnect','slack-disconnect');
INSERT INTO permissions (resource, action) VALUES ('alert_destinations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id, permission_id) SELECT 1840,id FROM permissions WHERE (resource,action)=('alert_destinations','update');
INSERT INTO authorization_scoped_grants (organization_id, member_id, api_key_id, role_id, scope, target_kind, target_id)
    VALUES (10,19,NULL,1840,'resource','notification_connections',1840),(10,NULL,15,1840,'resource','notification_connections',1841);`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=1840`)
		require.NoError(t, err)
	})
	status := func(id int) (string, bool) {
		t.Helper()
		var value string
		var empty bool
		require.NoError(t, db.QueryRow(t.Context(), `SELECT c.status, octet_length(g.encrypted_token_set)=0
FROM credentials c JOIN credential_oauth_grants g ON g.credential_id=c.id WHERE c.id=$1`, id).Scan(&value, &empty))
		return value, empty
	}
	for _, denial := range []struct{ token, connection string }{{reader, userConnection}, {user, sibling}, {machine, userConnection}} {
		request(t, http.MethodPost, first+denial.connection+"/disconnect", denial.token, "", http.StatusForbidden)
		require.Contains(t, current(denial.token, tool, args(denial.connection), http.StatusOK), "AUTH_FORBIDDEN")
	}
	request(t, http.MethodPost, second+userConnection+"/disconnect", user, "", http.StatusUnauthorized)
	require.Contains(t, current(user, tool, `{"path":{"slug":"second","notification_connection_slug":"disconnect-user"}}`, http.StatusOK), "VALIDATION_FAILED")
	// An audit write failure must preserve the attached grant and its ciphertext.
	exec(`ALTER TABLE events ADD CONSTRAINT fixture_disconnect_audit CHECK (entity_slug IS DISTINCT FROM 'disconnect-user') NOT VALID`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `ALTER TABLE events DROP CONSTRAINT IF EXISTS fixture_disconnect_audit`)
		require.NoError(t, err)
	})
	request(t, http.MethodPost, first+userConnection+"/disconnect", user, "", http.StatusInternalServerError)
	gotStatus, empty := status(1840)
	require.Equal(t, "active", gotStatus)
	require.False(t, empty)
	exec(`ALTER TABLE events DROP CONSTRAINT fixture_disconnect_audit`)

	for _, hit := range []struct {
		id                   int
		token, connection    string
		actorType, actorSlug string
		call                 mcpFixtureCall
	}{
		{1840, user, userConnection, "user", "member", current},
		{1841, machine, machineConnection, "api_key", "worker", legacy},
	} {
		result := mcpStructuredResult(t, hit.call(hit.token, tool, args(hit.connection), http.StatusOK))
		require.Contains(t, result, `"status":"revoked"`)
		require.NotContains(t, result, "private-account-material")
		require.NotContains(t, result, "unreadable-token-material")
		require.JSONEq(t, result, request(t, http.MethodPost, first+hit.connection+"/disconnect", hit.token, "", http.StatusOK))
		gotStatus, empty = status(hit.id)
		require.Equal(t, "revoked", gotStatus)
		require.True(t, empty)
		var count int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug=$1
AND event_class='security_audit' AND action='revoke' AND actor_type=$2 AND actor_slug=$3 AND metadata->>'outcome'='revoked_locally'`,
			hit.connection, hit.actorType, hit.actorSlug).Scan(&count))
		require.Equal(t, 1, count)
	}
	for _, id := range []int{1842, 1843} {
		gotStatus, empty = status(id)
		require.Equal(t, "active", gotStatus)
		require.False(t, empty)
	}
}
