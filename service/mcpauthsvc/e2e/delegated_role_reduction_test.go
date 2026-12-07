package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkRoleReductions(t *testing.T, db *pgxpool.Pool, readOnly, writer, machine string, request func(*testing.T, string, string, string, string, int) string, call, legacy mcpFixtureCall) {
	t.Helper()
	const org = "/organizations/first"
	const foreign = "/organizations/second"
	const rolePath = "/roles/separate-role"
	const siblingPath = "/roles/separate-sibling"
	const defaultPath = "/roles/default-fixture-role"
	const restRolePath = "/roles/separate-rest"
	const grantsPath = "/authorization/grants"
	const selectedGrant = grantsPath + "/synthetic-selected-grant"
	const deleteRole = "archive_role"
	const revoke = "revoke_role_grant"
	const roleArgs = `{"path":{"role_slug":"separate-role"}}`
	const siblingArgs = `{"path":{"role_slug":"separate-sibling"}}`
	const defaultArgs = `{"path":{"role_slug":"default-fixture-role"}}`
	const grantArgs = `{"path":{"grant_slug":"synthetic-selected-grant"}}`
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO roles (id,organization_id,name,slug,is_default) VALUES
 (3661,10,'Selected custom role','separate-role',false), (3662,10,'Sibling custom role','separate-sibling',false),
 (3663,20,'Foreign custom role','separate-role',false), (3664,10,'Role reduction operator','role-reduction',false),
 (3665,10,'Default role fixture','default-fixture-role',true), (3666,10,'REST custom role','separate-rest',false);
INSERT INTO permissions (resource,action) VALUES ('roles','delete'),('roles','update'),('roles','restore') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 3664,id FROM permissions WHERE resource='roles' AND action IN ('delete','update','restore');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,3664,'resource','roles',3661),(10,NULL,15,3664,'resource','roles',3662),(10,NULL,15,3664,'resource','roles',3665),(10,NULL,15,3664,'resource','roles',3666);
INSERT INTO authorization_scoped_grants (slug,organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES ('synthetic-selected-grant',10,NULL,15,14,'resource','projects',12),
       ('synthetic-rest-grant',10,NULL,15,13,'resource','projects',12),
       ('synthetic-sibling-grant',10,NULL,15,13,'resource','projects',11),
       ('synthetic-foreign-grant',20,NULL,25,23,'resource','projects',21);
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=3664 OR slug IN ('synthetic-selected-grant','synthetic-rest-grant','synthetic-sibling-grant','synthetic-foreign-grant');
DELETE FROM roles WHERE id IN (3661,3662,3663,3664,3665,3666);
DELETE FROM events WHERE organization_id=10 AND entity_type='role' AND (entity_slug IN ('separate-role','separate-sibling','separate-rest') OR metadata->>'grant_slug' IN ('synthetic-selected-grant','synthetic-rest-grant'));`)
		require.NoError(t, err)
	})
	denied := func(token, tool, args, restPath string) {
		t.Helper()
		require.Contains(t, call(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodDelete, org+restPath, token, "", http.StatusForbidden)
	}
	denied(readOnly, deleteRole, roleArgs, rolePath)
	denied(writer, deleteRole, siblingArgs, siblingPath)
	denied(machine, deleteRole, roleArgs, rolePath)
	denied(writer, revoke, grantArgs, selectedGrant)
	request(t, http.MethodDelete, foreign+rolePath, writer, "", http.StatusUnauthorized)
	require.Contains(t, call(machine, deleteRole, defaultArgs, http.StatusOK), "ROLE_CANNOT_DELETE_DEFAULT")
	require.Contains(t, request(t, http.MethodDelete, org+defaultPath, machine, "", http.StatusBadRequest), "ROLE_CANNOT_DELETE_DEFAULT")
	require.JSONEq(t, `{}`, mcpStructuredResult(t, call(writer, deleteRole, roleArgs, http.StatusOK)))
	require.JSONEq(t, `{}`, mcpStructuredResult(t, legacy(machine, deleteRole, siblingArgs, http.StatusOK)))
	request(t, http.MethodDelete, org+restRolePath, machine, "", http.StatusNoContent)
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,3664,'organization','organizations',10),(10,NULL,15,3664,'organization','organizations',10);`)
	denied(readOnly, revoke, grantArgs, selectedGrant)
	denied(machine, revoke, grantArgs, selectedGrant)
	request(t, http.MethodDelete, foreign+grantsPath+"/synthetic-foreign-grant", writer, "", http.StatusUnauthorized)
	request(t, http.MethodPost, org+rolePath+"/restore", writer, "", http.StatusForbidden)
	request(t, http.MethodPost, org+grantsPath, writer, `{}`, http.StatusForbidden)
	require.JSONEq(t, `{}`, mcpStructuredResult(t, call(writer, revoke, grantArgs, http.StatusOK)))
	require.Contains(t, call(writer, revoke, grantArgs, http.StatusOK), "NOT_FOUND")
	request(t, http.MethodDelete, org+selectedGrant, writer, "", http.StatusNotFound)
	request(t, http.MethodDelete, org+grantsPath+"/synthetic-rest-grant", writer, "", http.StatusNoContent)
	var localArchived, protectedActive, grantsRetained, grantsRevoked, audited int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT
 (SELECT count(*) FROM roles WHERE id IN (3661,3662,3666) AND deleted_at IS NOT NULL),
 (SELECT count(*) FROM roles WHERE id IN (3663,3665) AND deleted_at IS NULL),
 (SELECT count(*) FROM authorization_scoped_grants WHERE slug IN ('synthetic-sibling-grant','synthetic-foreign-grant')),
 (SELECT count(*) FROM authorization_scoped_grants WHERE slug IN ('synthetic-selected-grant','synthetic-rest-grant')),
 (SELECT count(*) FROM events WHERE organization_id=10 AND event_class='security_audit' AND entity_type='role' AND (
   (action='delete' AND actor_slug='member' AND entity_slug='separate-role') OR
   (action='delete' AND actor_slug='worker' AND entity_slug IN ('separate-sibling','separate-rest')) OR
   (action='update' AND actor_slug='member' AND metadata->>'grant_slug' IN ('synthetic-selected-grant','synthetic-rest-grant') AND metadata->>'grant_change'='revoke')))`).Scan(&localArchived, &protectedActive, &grantsRetained, &grantsRevoked, &audited))
	require.Equal(t, 3, localArchived)
	require.Equal(t, 2, protectedActive)
	require.Equal(t, 2, grantsRetained)
	require.Zero(t, grantsRevoked)
	require.Equal(t, 5, audited)
}
