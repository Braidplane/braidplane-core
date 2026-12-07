package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
)

func checkAPIKeyRevocation(t *testing.T, db *pgxpool.Pool, tokens *mcpauthsvc.TokenService, resource, reader, user, machine string,
	request func(*testing.T, string, string, string, string, int) string,
	modern, legacy mcpFixtureCall, afterResolve *func(context.Context, model.AuthorizationTarget) error,
) {
	t.Helper()
	const path = "/organizations/first/api-keys/"
	const userKey, machineKey, RESTKey = "revoke-user-key", "revoke-machine-key", "revoke-rest-key"
	const different, sibling = "revoke-different-role", "revoke-other-same-role"
	const tool = "revoke_api_key"
	args := func(key string) string { return fmt.Sprintf(`{"path":{"api_key_slug":%q}}`, key) }
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO roles (id,organization_id,slug,name) VALUES (3740,10,'key-revoke-fixture','Key revocation fixture');
INSERT INTO permissions (resource,action) VALUES ('api_keys','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 3740,id FROM permissions WHERE (resource,action)=('api_keys','delete');
INSERT INTO api_keys (id,organization_id,slug,name,token_hash,token_prefix,role_id) VALUES
 (3740,10,'revoke-user-key','User target','synthetic-private-key-hash-3740','safe-3740',14),
 (3741,10,'revoke-machine-key','Machine target','synthetic-private-key-hash-3741','safe-3741',13),
 (3742,10,'revoke-rest-key','REST target','synthetic-private-key-hash-3742','safe-3742',13),
 (3743,10,'revoke-different-role','Different role target','synthetic-private-key-hash-3743','safe-3743',14),
 (3744,10,'revoke-other-same-role','Sibling key','synthetic-private-key-hash-3744','safe-3744',13),
 (3745,20,'revoke-user-key','Foreign fixture key','synthetic-private-key-hash-3745','safe-3745',23);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3740,'resource','api_keys',3740),
 (10,NULL,15,3740,'resource','api_keys',3741),
 (10,NULL,15,3740,'resource','api_keys',3742),
 (10,NULL,15,3740,'resource','api_keys',3743);
`)
	t.Cleanup(func() {
		*afterResolve = nil
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
UPDATE api_keys SET role_id=13, can_manage_api_keys=true WHERE id=15;
DELETE FROM events WHERE entity_type='api_key' AND entity_slug IN ('revoke-user-key','revoke-machine-key','revoke-rest-key');
DELETE FROM authorization_scoped_grants WHERE role_id=3740;
DELETE FROM roles WHERE id=3740;
DELETE FROM api_keys WHERE id BETWEEN 3740 AND 3745;
`)
		require.NoError(t, err)
	})
	backing, err := tokens.RegisterMachineClient(t.Context(), "first", machineKey)
	require.NoError(t, err)
	backedTokens, err := tokens.IssueMachineTokens(t.Context(), backing.MachineClientCredentials, resource)
	require.NoError(t, err)
	request(t, http.MethodGet, "/organizations/first", backedTokens.AccessToken, "", http.StatusOK)
	requireMCPErrorCode(t, modern(reader, tool, args(userKey), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(user, tool, args(machineKey), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, legacy(machine, tool, args(different), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodDelete, path+different, machine, "", http.StatusForbidden)
	request(t, http.MethodDelete, path+sibling, machine, "", http.StatusForbidden)
	request(t, http.MethodDelete, "/organizations/second/api-keys/"+userKey, user, "", http.StatusUnauthorized)
	request(t, http.MethodPost, path+userKey+"/delete", user, "{}", http.StatusForbidden)
	exec("UPDATE api_keys SET can_manage_api_keys=false WHERE id=15")
	requireMCPErrorCode(t, legacy(machine, tool, args(machineKey), http.StatusOK), "AUTH_FORBIDDEN")
	exec("UPDATE api_keys SET can_manage_api_keys=true WHERE id=15")

	*afterResolve = func(ctx context.Context, target model.AuthorizationTarget) error {
		if target.Kind == "api_keys" && target.Slug == machineKey {
			_, err := db.Exec(ctx, "UPDATE api_keys SET role_id=14 WHERE id=15")
			return err
		}
		return nil
	}
	requireMCPErrorCode(t, legacy(machine, tool, args(machineKey), http.StatusOK), "AUTH_FORBIDDEN")
	*afterResolve = nil
	exec("UPDATE api_keys SET role_id=13 WHERE id=15")

	require.JSONEq(t, "{}", mcpStructuredResult(t, modern(user, tool, args(userKey), http.StatusOK)))
	require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machine, tool, args(machineKey), http.StatusOK)))
	request(t, http.MethodDelete, path+RESTKey, machine, "", http.StatusNoContent)
	request(t, http.MethodGet, "/organizations/first", backedTokens.AccessToken, "", http.StatusUnauthorized)

	var revoked, unaffected int
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FILTER (WHERE id BETWEEN 3740 AND 3742 AND revoked_at IS NOT NULL),
       count(*) FILTER (WHERE id BETWEEN 3743 AND 3745 AND revoked_at IS NULL)
FROM api_keys WHERE id BETWEEN 3740 AND 3745
`).Scan(&revoked, &unaffected))
	require.Equal(t, 3, revoked)
	require.Equal(t, 3, unaffected)
	var userAudit, machineAudit int
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FILTER (WHERE actor_type='user' AND actor_slug='member' AND entity_slug='revoke-user-key'),
       count(*) FILTER (WHERE actor_type='api_key' AND actor_slug='worker' AND entity_slug IN ('revoke-machine-key','revoke-rest-key'))
FROM events WHERE entity_type='api_key' AND action='revoke' AND organization_id=10
`).Scan(&userAudit, &machineAudit))
	require.Equal(t, 1, userAudit)
	require.Equal(t, 2, machineAudit)
}
