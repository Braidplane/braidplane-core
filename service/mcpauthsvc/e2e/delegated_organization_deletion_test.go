package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkMCPOrganizationDeletion(
	t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService,
	admission *observedAdmission, clientID, resource string,
	issueUser func(*testing.T, slug.Slug, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	request func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	const user = "organization-deletion-fixture"
	const tool = "delete_organization"
	const wrong = `{"body":{"confirmation":"first"}}`
	exec := func(t *testing.T, sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql, args...)
		require.NoError(t, err)
	}
	exec(t, `INSERT INTO users (slug,email,role,verified_at)
VALUES ('organization-deletion-fixture','organization-deletion@example.test','user',now());
INSERT INTO permissions (resource,action) VALUES ('organizations','delete') ON CONFLICT DO NOTHING`)
	for _, mode := range []struct {
		name, protocol string
		machine        bool
	}{
		{name: "modern", protocol: "2026-07-28"},
		{name: "legacy", protocol: "2025-11-25", machine: true},
		{name: "rest"},
	} {
		t.Run(mode.name, func(t *testing.T) {
			org := slug.Slug("organization-deletion-" + mode.name)
			path := "/organizations/" + org.String()
			body := fmt.Sprintf(`{"confirmation":%q}`, org)
			args := `{"body":` + body + `}`
			var orgID, roleID int32
			require.NoError(t, db.QueryRow(t.Context(), `INSERT INTO organizations (name,slug)
VALUES ('Disposable organization',$1) RETURNING id`, org).Scan(&orgID))
			require.NoError(t, db.QueryRow(t.Context(), `INSERT INTO roles (organization_id,name,slug)
VALUES ($1,'Deletion role','deletion-role') RETURNING id`, orgID).Scan(&roleID))
			exec(t, `INSERT INTO organization_members (organization_id,user_id,role_id)
SELECT $1,id,$2 FROM users WHERE slug=$3`, orgID, roleID, user)
			writer := issueUser(t, user, org, mcpauthsvc.ConsentReadWrite).AccessToken
			reader := issueUser(t, user, org, mcpauthsvc.ConsentReadOnly).AccessToken
			var call mcpFixtureCall
			if mode.protocol != "" {
				call = newMCPFixtureCallForVersion(t, server, tokens, mode.protocol)
				requireMCPErrorCode(t, call(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
			} else {
				request(t, http.MethodDelete, path, writer, body, http.StatusForbidden)
			}
			exec(t, `INSERT INTO role_permissions (role_id,permission_id) SELECT $1,id FROM permissions
WHERE (resource,action)=('organizations','delete')`, roleID)
			if mode.machine {
				exec(t, `INSERT INTO api_keys (organization_id,slug,name,token_hash,token_prefix,role_id)
VALUES ($1,'fixture-organization-key','Organization fixture key','synthetic-organization-key','fixture',$2)`, orgID, roleID)
				registration, err := tokens.RegisterMachineClient(t.Context(), org, "fixture-organization-key")
				require.NoError(t, err)
				pair, err := tokens.IssueMachineTokens(t.Context(), registration.MachineClientCredentials, resource)
				require.NoError(t, err)
				writer = pair.AccessToken
			}
			request(t, http.MethodDelete, "/organizations/first", writer, `{"confirmation":"first"}`, http.StatusUnauthorized)
			if call != nil {
				requireMCPErrorCode(t, call(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				requireMCPErrorCode(t, call(writer, tool, wrong, http.StatusOK), "VALIDATION_FAILED")
			} else {
				request(t, http.MethodDelete, path, reader, body, http.StatusForbidden)
				request(t, http.MethodDelete, path, writer, `{"confirmation":"first"}`, http.StatusBadRequest)
			}

			exec(t, `INSERT INTO projects (organization_id,name,slug) VALUES ($1,'Blocks deletion','blocking-project')`, orgID)
			if call != nil {
				requireMCPErrorCode(t, call(writer, tool, args, http.StatusOK), "ORGANIZATION_DELETION_BLOCKED")
			} else {
				require.Contains(t, request(t, http.MethodDelete, path, writer, body, http.StatusConflict), "ORGANIZATION_DELETION_BLOCKED")
			}
			exec(t, `DELETE FROM projects WHERE organization_id=$1 AND slug='blocking-project'`, orgID)

			if mode.name == "modern" {
				admission.afterWriteCheck = func(ctx context.Context) error {
					return tokens.RevokeUserToken(postgres.WithoutTransactionChecks(ctx), writer, clientID, resource)
				}
				t.Cleanup(func() { admission.afterWriteCheck = nil })
				requireMCPErrorCode(t, call(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				admission.afterWriteCheck = nil
				writer = issueUser(t, user, org, mcpauthsvc.ConsentReadWrite).AccessToken
			}
			exec(t, `INSERT INTO events (organization_id,slug,actor_type,entity_type,action,event_class)
VALUES ($1,'synthetic-org-delete-audit','system','organization','update','security_audit')`, orgID)
			var exists bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM organizations WHERE id=$1)`, orgID).Scan(&exists))
			require.True(t, exists)
			if call != nil {
				raw := call(writer, tool, args, http.StatusOK)
				require.JSONEq(t, `{}`, mcpStructuredResult(t, raw))
				call(writer, tool, args, http.StatusUnauthorized)
			} else {
				request(t, http.MethodDelete, path, writer, body, http.StatusNoContent)
				request(t, http.MethodDelete, path, writer, body, http.StatusUnauthorized)
			}
			require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM organizations WHERE id=$1)`, orgID).Scan(&exists))
			require.False(t, exists)
			var auditRetained bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM events
WHERE organization_id=$1 AND slug='synthetic-org-delete-audit')`, orgID).Scan(&auditRetained))
			require.False(t, auditRetained)
		})
	}
	var sharedOrg bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM organizations WHERE slug='first')`).Scan(&sharedOrg))
	require.True(t, sharedOrg)
}
