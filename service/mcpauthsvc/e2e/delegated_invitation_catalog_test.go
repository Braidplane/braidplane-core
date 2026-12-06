package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func checkInvitationCatalog(t *testing.T, db *pgxpool.Pool, audit *projectAudit, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, call func(string, string, string, int) string) {
	t.Helper()
	const path = "/organizations/first/member-invitations"
	const members = "/organizations/first/members"
	const listArgs = `{"query":{"status":"expired","order":"asc","limit":1.0}}`
	const getArgs = `{"path":{"invitation_slug":"expired-invite"}}`
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id IN (181,185);
DELETE FROM organization_member_invitations WHERE id IN (181,182,183,184);
DELETE FROM roles WHERE id IN (181,185);
DELETE FROM organization_members WHERE id=188;
DELETE FROM users WHERE id=188;
`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO users (id,slug,email,role,verified_at)
VALUES (188,'listed-member','listed-member@example.test','user',now());
INSERT INTO organization_members (id,organization_id,user_id,role_id)
VALUES (188,10,188,13);
INSERT INTO organization_member_invitations (id,organization_id,slug,email,role_id,invited_by_user_id,token_hash,expires_at,created_at)
VALUES (181,10,'expired-invite','first-invite@example.test',13,18,'synthetic-invitation-secret-first',now()-interval '2 days',now()-interval '9 days'),
       (182,10,'other-expired-invite','second-invite@example.test',13,18,'synthetic-invitation-secret-second',now()-interval '1 day',now()-interval '8 days'),
       (183,10,'pending-invite','pending-invite@example.test',13,18,'synthetic-invitation-secret-pending',now()+interval '1 day',now()-interval '6 days'),
       (184,20,'expired-invite','foreign-invite@example.test',23,18,'synthetic-invitation-secret-foreign',now()-interval '2 days',now()-interval '9 days');
INSERT INTO roles (id,organization_id,name,slug) VALUES (181,10,'Invitation reader','invitation-reader');
INSERT INTO permissions (resource,action) VALUES ('members','read'),('members','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 181,id FROM permissions WHERE (resource,action) IN (('members','read'),('members','update'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,181,'resource','member_invitations',181),(10,NULL,15,181,'resource','member_invitations',181);
`)
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, path, token, "", http.StatusForbidden)
		request(t, http.MethodGet, members, token, "", http.StatusForbidden)
		requireQueryCatalogToolError(t, call(token, "list_member_invitations", listArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, call(token, "list_members", "{}", http.StatusOK), "AUTH_FORBIDDEN")
		body := request(t, http.MethodGet, path+"/expired-invite", token, "", http.StatusOK)
		require.JSONEq(t, body, mcpStructuredResult(t, call(token, "get_member_invitation", getArgs, http.StatusOK)))
		var invitation api.MemberInvitation
		require.NoError(t, json.Unmarshal([]byte(body), &invitation))
		require.Equal(t, "expired", string(invitation.Status))
		require.Equal(t, "first-invite@example.test", string(invitation.Email))
		require.NotNil(t, invitation.ExpiredAt)
		require.Equal(t, invitation.ExpiresAt, *invitation.ExpiredAt)
		require.Nil(t, invitation.InvitedByUserSlug)
		require.Nil(t, invitation.AcceptedUserSlug)
		require.Contains(t, body, `"invited_by_user_slug":null`)
		require.Contains(t, body, `"accepted_user_slug":null`)
		require.NotContains(t, body, "synthetic-invitation-secret")
		request(t, http.MethodGet, path+"/other-expired-invite", token, "", http.StatusForbidden)
		denied := call(token, "get_member_invitation", `{"path":{"invitation_slug":"other-expired-invite"}}`, http.StatusOK)
		require.Contains(t, denied, `"isError":true`)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		request(t, http.MethodGet, "/organizations/second/member-invitations/expired-invite", token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, "/organizations/second/member-invitations", token, "", http.StatusUnauthorized)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,181,'organization','organizations',10),(10,NULL,15,181,'organization','organizations',10);
`)
	for _, token := range []string{user, machine} {
		prefix := path + "?status=expired&order=asc&limit=1"
		body := request(t, http.MethodGet, prefix, token, "", http.StatusOK)
		require.JSONEq(t, body, mcpStructuredResult(t, call(token, "list_member_invitations", listArgs, http.StatusOK)))
		var page api.MemberInvitationListResponse
		require.NoError(t, json.Unmarshal([]byte(body), &page))
		require.Len(t, page.Invitations, 1)
		require.Equal(t, "expired-invite", page.Invitations[0].Slug)
		require.True(t, page.HasMore)
		require.NotNil(t, page.NextCursor)
		next := request(t, http.MethodGet, prefix+"&cursor="+url.QueryEscape(*page.NextCursor), token, "", http.StatusOK)
		require.Contains(t, next, `"slug":"other-expired-invite"`)
		require.NotContains(t, next, "foreign-invite")
		nextArgs := fmt.Sprintf(`{"query":{"status":"expired","order":"asc","limit":1,"cursor":%q,"direction":"next"}}`, *page.NextCursor)
		require.JSONEq(t, next, mcpStructuredResult(t, call(token, "list_member_invitations", nextArgs, http.StatusOK)))
		var nextPage api.MemberInvitationListResponse
		require.NoError(t, json.Unmarshal([]byte(next), &nextPage))
		require.NotNil(t, nextPage.PrevCursor)
		previous := request(t, http.MethodGet, prefix+"&direction=prev&cursor="+url.QueryEscape(*nextPage.PrevCursor), token, "", http.StatusOK)
		require.JSONEq(t, body, previous)
		previousArgs := fmt.Sprintf(`{"query":{"status":"expired","order":"asc","limit":1,"cursor":%q,"direction":"prev"}}`, *nextPage.PrevCursor)
		require.JSONEq(t, previous, mcpStructuredResult(t, call(token, "list_member_invitations", previousArgs, http.StatusOK)))
		pending := request(t, http.MethodGet, path+"?status=pending", token, "", http.StatusOK)
		require.Contains(t, pending, `"slug":"pending-invite"`)
		require.NotContains(t, pending, "expired-invite")

		firstMembers := request(t, http.MethodGet, members+"?limit=1", token, "", http.StatusOK)
		require.JSONEq(t, firstMembers, mcpStructuredResult(t, call(token, "list_members", `{"query":{"limit":1e0}}`, http.StatusOK)))
		var firstMemberPage api.MemberListResponse
		require.NoError(t, json.Unmarshal([]byte(firstMembers), &firstMemberPage))
		require.Len(t, firstMemberPage.Members, 1)
		require.NotNil(t, firstMemberPage.NextCursor)
		nextMembers := request(t, http.MethodGet, members+"?limit=1&direction=next&cursor="+url.QueryEscape(*firstMemberPage.NextCursor), token, "", http.StatusOK)
		nextMemberArgs := fmt.Sprintf(`{"query":{"limit":1,"cursor":%q,"direction":"next"}}`, *firstMemberPage.NextCursor)
		require.JSONEq(t, nextMembers, mcpStructuredResult(t, call(token, "list_members", nextMemberArgs, http.StatusOK)))
		var nextMemberPage api.MemberListResponse
		require.NoError(t, json.Unmarshal([]byte(nextMembers), &nextMemberPage))
		require.Len(t, nextMemberPage.Members, 1)
		require.NotNil(t, nextMemberPage.PrevCursor)
		previousMembers := request(t, http.MethodGet, members+"?limit=1&direction=prev&cursor="+url.QueryEscape(*nextMemberPage.PrevCursor), token, "", http.StatusOK)
		require.JSONEq(t, firstMembers, previousMembers)
		previousMemberArgs := fmt.Sprintf(`{"query":{"limit":1,"cursor":%q,"direction":"prev"}}`, *nextMemberPage.PrevCursor)
		require.JSONEq(t, previousMembers, mcpStructuredResult(t, call(token, "list_members", previousMemberArgs, http.StatusOK)))
		request(t, http.MethodGet, "/organizations/second/members", token, "", http.StatusUnauthorized)
	}
	request(t, http.MethodPost, path+"/expired-invite/resend", writer, "", http.StatusForbidden)
	var pendingCount int
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FROM organization_member_invitations WHERE id IN (181,182,183,184) AND status='pending' AND expired_at IS NULL
`).Scan(&pendingCount))
	require.Equal(t, 4, pendingCount)
	require.Empty(t, audit.actors)
	nativeResult := request(t, http.MethodGet, path+"/expired-invite", native, "", http.StatusOK)
	require.Contains(t, nativeResult, `"invited_by_user_slug":"member"`)
	require.Equal(t, []model.EventActor{model.SystemEventActor()}, audit.actors)
	var storedStatus string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT status FROM organization_member_invitations WHERE id=181`).Scan(&storedStatus))
	require.Equal(t, "expired", storedStatus)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=181`)
	request(t, http.MethodGet, path+"/expired-invite", user, "", http.StatusForbidden)
	denied := call(user, "get_member_invitation", getArgs, http.StatusOK)
	require.Contains(t, denied, `"isError":true`)
	require.Contains(t, denied, "AUTH_FORBIDDEN")
	request(t, http.MethodGet, path, machine, "", http.StatusForbidden)
	requireQueryCatalogToolError(t, call(machine, "list_member_invitations", listArgs, http.StatusOK), "AUTH_FORBIDDEN")
	requireQueryCatalogToolError(t, call(user, "list_members", "{}", http.StatusOK), "AUTH_FORBIDDEN")

	const revoke = "revoke_member_invitation"
	const pendingArgs = `{"path":{"invitation_slug":"pending-invite"}}`
	const elapsedArgs = `{"path":{"invitation_slug":"other-expired-invite"}}`
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (185,10,'Exact invitation revoker','invitation-revoker');
INSERT INTO permissions (resource,action) VALUES ('members','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 185,id FROM permissions WHERE (resource,action) IN (('members','read'),('members','delete'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,185,'resource','member_invitations',183),(10,NULL,15,185,'resource','member_invitations',182);
`)
	for _, denied := range []struct{ token, args, slug string }{
		{user, pendingArgs, "pending-invite"}, {writer, elapsedArgs, "other-expired-invite"}, {machine, pendingArgs, "pending-invite"},
	} {
		require.Contains(t, call(denied.token, revoke, denied.args, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPost, path+"/"+denied.slug+"/revoke", denied.token, "", http.StatusForbidden)
	}
	request(t, http.MethodPost, "/organizations/second/member-invitations/expired-invite/revoke", writer, "", http.StatusUnauthorized)
	revoked := mcpStructuredResult(t, call(writer, revoke, pendingArgs, http.StatusOK))
	require.Contains(t, revoked, `"status":"revoked"`)
	require.Contains(t, revoked, `"invited_by_user_slug":null`)
	require.NotContains(t, revoked, "synthetic-invitation-secret")
	require.JSONEq(t, revoked, request(t, http.MethodGet, path+"/pending-invite", writer, "", http.StatusOK))
	require.Contains(t, call(writer, revoke, pendingArgs, http.StatusOK), "MEMBER_INVITATION_NOT_PENDING")
	require.Contains(t, request(t, http.MethodPost, path+"/pending-invite/revoke", writer, "", http.StatusBadRequest), "MEMBER_INVITATION_NOT_PENDING")
	expired := mcpStructuredResult(t, call(machine, revoke, elapsedArgs, http.StatusOK))
	require.Contains(t, expired, `"status":"expired"`)
	require.JSONEq(t, expired, request(t, http.MethodGet, path+"/other-expired-invite", machine, "", http.StatusOK))
	require.Equal(t, []model.EventActor{model.SystemEventActor(), model.UserEventActor("member"), model.APIKeyEventActor("worker")}, audit.actors)
	var foreignStatus string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT status FROM organization_member_invitations WHERE id=184`).Scan(&foreignStatus))
	require.Equal(t, "pending", foreignStatus)
}
