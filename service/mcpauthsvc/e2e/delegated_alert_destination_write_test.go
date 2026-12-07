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

func checkAlertDestinationWrites(t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService, writer, machine, readOnly string,
	rest func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (8301,8302,8303)`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES
  (8301,10,'Alert destination creator','alert-write-creator'),(8302,10,'Alert destination editor','alert-write-editor'),
  (8303,10,'Connection reader','alert-write-connection-reader');
INSERT INTO permissions (resource,action)
  VALUES ('alert_destinations','create'),('alert_destinations','update'),('alert_destinations','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 8301,id FROM permissions WHERE resource='alert_destinations' AND action='create';
INSERT INTO role_permissions (role_id,permission_id) SELECT 8302,id FROM permissions WHERE resource='alert_destinations' AND action IN ('update','read');
INSERT INTO role_permissions (role_id,permission_id) SELECT 8303,id FROM permissions WHERE resource='alert_destinations' AND action='read';
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
  VALUES (10,19,8301,'organization','organizations',10);
INSERT INTO credentials (id,organization_id,slug,kind,status)
  VALUES (8301,10,'alert-write-local','oauth2_grant','active'),(8302,20,'alert-write-other','oauth2_grant','active');
INSERT INTO credential_oauth_grants (credential_id,provider,encrypted_token_set,account)
  VALUES (8301,'slack','synthetic-ciphertext'::bytea,'{}'),(8302,'slack','synthetic-ciphertext'::bytea,'{}');
INSERT INTO notification_connections (organization_id,slug,name,provider,credential_id)
  VALUES (10,'alert-write-local','Synthetic local connection','slack',8301),(20,'alert-write-other','Synthetic foreign connection','slack',8302);
`)
	const (
		destination = "/organizations/first/alert-destinations"
		email       = `{"slug":"alert-write-email","name":"Synthetic email","type":"email","non_secret_config":{"recipients":["alerts@example.test"]}}`
		slack       = `{"slug":"alert-write-slack","name":"Synthetic Slack","type":"slack","non_secret_config":{"connection_slug":"alert-write-local"}}`
		foreign     = `{"slug":"alert-write-foreign","name":"Synthetic Slack","type":"slack","non_secret_config":{"connection_slug":"alert-write-other"}}`
		update      = `{"name":"Synthetic Slack target","type":"slack","non_secret_config":{"connection_slug":"alert-write-local"},"enabled":false}`
		emailPath   = `"path":{"alert_destination_slug":"alert-write-email"}`
		updateArgs  = `{` + emailPath + `,"body":` + update + `}`
		createTool  = "create_alert_destination"
		updateTool  = "update_alert_destination"
	)
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	requireMCPErrorCode(t, modern(readOnly, createTool, `{"body":`+email+`}`, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(writer, createTool, `{"body":`+slack+`}`, http.StatusOK), "AUTH_FORBIDDEN")
	rest(t, http.MethodPost, destination, writer, slack, http.StatusForbidden)
	created := mcpStructuredResult(t, modern(writer, createTool, `{"body":`+email+`}`, http.StatusOK))
	require.Contains(t, created, `"slug":"alert-write-email"`)
	requireMCPErrorCode(t, legacy(machine, updateTool, updateArgs, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
  SELECT 10,15,8302,'resource','alert_destinations',id FROM alert_destinations WHERE organization_id=10 AND slug='alert-write-email';
`)
	requireMCPErrorCode(t, legacy(machine, updateTool, updateArgs, http.StatusOK), "AUTH_FORBIDDEN")
	rest(t, http.MethodPut, destination+"/alert-write-email", machine, update, http.StatusForbidden)
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
  SELECT 10,19,8303,'resource','notification_connections',id FROM notification_connections WHERE organization_id=10 AND slug='alert-write-local';
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
  SELECT 10,15,8303,'resource','notification_connections',id FROM notification_connections WHERE organization_id=10 AND slug='alert-write-local';
`)
	requireMCPErrorCode(t, modern(writer, createTool, `{"body":`+foreign+`}`, http.StatusOK), "AUTH_FORBIDDEN")
	slackCreated := mcpStructuredResult(t, modern(writer, createTool, `{"body":`+slack+`}`, http.StatusOK))
	require.Contains(t, slackCreated, `"connection_slug":"alert-write-local"`)
	require.NotContains(t, slackCreated, "synthetic-ciphertext")
	requireMCPErrorCode(t, legacy(machine, updateTool, `{"path":{"alert_destination_slug":"alert-write-slack"},"body":`+update+`}`, http.StatusOK), "AUTH_FORBIDDEN")
	updated := mcpStructuredResult(t, legacy(machine, updateTool, updateArgs, http.StatusOK))
	require.Contains(t, updated, `"enabled":false`)
	require.JSONEq(t, rest(t, http.MethodGet, destination+"/alert-write-email", machine, "", http.StatusOK), updated)
	require.Contains(t, rest(t, http.MethodPut, destination+"/alert-write-email", machine, update, http.StatusOK), "Synthetic Slack target")
}
