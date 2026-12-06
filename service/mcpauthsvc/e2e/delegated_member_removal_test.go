package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func checkMemberRemoval(t *testing.T, db *pgxpool.Pool, audit *projectAudit, readOnly, user, machine string, issueTarget func(*testing.T) string, request func(*testing.T, string, string, string, string, int) string, call func(string, string, string, int) string) {
	t.Helper()
	const first = "/organizations/first/members"
	const second = "/organizations/second/members"
	const targetPath = "/member-to-remove"
	const siblingPath = "/sibling-member-to-remove"
	const adminPath = "/last-administrator"
	const tool = "remove_member"
	const targetArgs = `{"path":{"user_slug":"member-to-remove"}}`
	const siblingArgs = `{"path":{"user_slug":"sibling-member-to-remove"}}`
	const adminArgs = `{"path":{"user_slug":"last-administrator"}}`
	auditStart := len(audit.actors)
	_, err := db.Exec(t.Context(), `
INSERT INTO users (id,slug,email,full_name,role,verified_at) VALUES
 (3683,'member-to-remove','member-to-remove@example.test','Selected member','user',now()),
 (3684,'sibling-member-to-remove','sibling-member@example.test','Sibling member','user',now()),
 (3685,'last-administrator','last-administrator@example.test','Last administrator','user',now());
INSERT INTO roles (id,organization_id,name,slug) VALUES
 (3681,10,'Administrator','admin'),(3682,10,'Member removal operator','member-removal-operator');
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES
 (3683,10,3683,13),(3684,10,3684,13),(3685,10,3685,3681),(3686,20,3683,23);
INSERT INTO permissions (resource,action) VALUES ('members','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3682,id FROM permissions WHERE (resource,action)=('members','delete');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3682,'resource','members',3683),(10,19,NULL,3682,'resource','members',3685),
 (10,NULL,15,3682,'resource','members',3684);
`)
	require.NoError(t, err)
	t.Cleanup(func() {
		audit.actors = audit.actors[:auditStart]
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=3682;
DELETE FROM organization_members WHERE id IN (3683,3684,3685,3686);
DELETE FROM roles WHERE id IN (3681,3682);
DELETE FROM users WHERE id IN (3683,3684,3685);`)
		require.NoError(t, err)
	})
	target := issueTarget(t)
	require.Contains(t, mcpStructuredResult(t, call(target, "get_organization", `{}`, http.StatusOK)), `"slug":"first"`)
	for _, denial := range []struct{ token, args, suffix string }{
		{readOnly, targetArgs, targetPath}, {machine, targetArgs, targetPath}, {user, siblingArgs, siblingPath},
	} {
		require.Contains(t, call(denial.token, tool, denial.args, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodDelete, first+denial.suffix, denial.token, "", http.StatusForbidden)
	}
	request(t, http.MethodDelete, second+targetPath, user, "", http.StatusUnauthorized)
	require.Contains(t, call(user, tool, adminArgs, http.StatusOK), "CANNOT_REMOVE_OWNER")
	require.Contains(t, request(t, http.MethodDelete, first+adminPath, user, "", http.StatusBadRequest), "CANNOT_REMOVE_OWNER")
	require.Empty(t, audit.actors[auditStart:])
	require.JSONEq(t, `{}`, mcpStructuredResult(t, call(user, tool, targetArgs, http.StatusOK)))
	call(target, "get_organization", `{}`, http.StatusUnauthorized)
	request(t, http.MethodGet, "/organizations/first", target, "", http.StatusUnauthorized)
	require.JSONEq(t, `{}`, mcpStructuredResult(t, call(machine, tool, siblingArgs, http.StatusOK)))
	var removed, kept, grants int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM organization_members WHERE id IN (3683,3684)),
(SELECT count(*) FROM organization_members WHERE id IN (3685,3686)), (SELECT count(*) FROM mcp_oauth_grants WHERE member_id=3683)`).Scan(&removed, &kept, &grants))
	require.Zero(t, removed)
	require.Equal(t, 2, kept)
	require.Zero(t, grants)
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker")}, audit.actors[auditStart:])
}
