package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkProofDisablement(t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService, audit *projectAudit, writer, machine, readOnly string,
	rest func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	startAudit := len(audit.actors)
	t.Cleanup(func() {
		audit.actors = audit.actors[:startAudit]
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (18453,18454)`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES
  (18453,10,'Proof disable source writer','proof-disable-source-writer'),(18454,10,'Proof disable pipeline writer','proof-disable-pipeline-writer');
INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 18453,id FROM permissions WHERE resource='datasources' AND action='update';
INSERT INTO role_permissions (role_id,permission_id) SELECT 18454,id FROM permissions WHERE resource='pipelines' AND action='update';
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
  (18453,10,'proof-disable-key','static_secret','git','active','synthetic-proof-secret'::bytea),
  (18454,20,'proof-disable-key','static_secret','git','active','synthetic-proof-secret'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active,proof_enabled,proof_checks_enabled) VALUES
  (18453,10,18453,'proof-disable-local','Local Proof fixture','git','{"repo_url":"https://git.example.test/local.git"}',true,true,true),
  (18454,20,18454,'proof-disable-local','Foreign Proof fixture','git','{"repo_url":"https://git.example.test/foreign.git"}',true,true,true);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
  VALUES (10,19,NULL,18453,'resource','datasources',18453),(10,NULL,15,18453,'resource','datasources',18453);
`)
	const (
		tool    = "disable_data_source_proof"
		args    = `{"path":{"ds_slug":"proof-disable-local"}}`
		route   = "/organizations/first/data-sources/proof-disable-local/proof"
		enable  = `{"enabled":true,"publish_checks":true,"expected_repository_id":"fixture","targets":[]}`
		disable = `{"enabled":false,"publish_checks":false,"expected_repository_id":"","targets":[]}`
	)
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
  VALUES (10,19,NULL,18454,'organization','organizations',10),(10,NULL,15,18454,'organization','organizations',10);
`)
	requireMCPErrorCode(t, modern(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	rest(t, http.MethodPut, route, readOnly, disable, http.StatusForbidden)
	requireMCPErrorCode(t, modern(writer, tool, `{"path":{"ds_slug":"proof-disable-local"},"body":`+enable+`}`, http.StatusOK), "VALIDATION_FAILED")
	require.Contains(t, rest(t, http.MethodPut, route, writer, enable, http.StatusForbidden), "PROOF_ENABLE_REQUIRES_PROVIDER_AUTHORITY")
	requireMCPErrorCode(t, modern(writer, tool, `{"path":{"ds_slug":"foreign-only"}}`, http.StatusOK), "AUTH_FORBIDDEN")
	rest(t, http.MethodPut, "/organizations/second/data-sources/proof-disable-local/proof", writer, disable, http.StatusUnauthorized)
	require.Len(t, audit.actors, startAudit)

	check := func(result string) {
		t.Helper()
		require.Contains(t, result, `"data_source_slug":"proof-disable-local"`)
		require.Contains(t, result, `"enabled":false`)
		require.Contains(t, result, `"publish_checks":false`)
		require.NotContains(t, result, "synthetic-proof-secret")
	}
	const receipt = `{"data_source_slug":"proof-disable-local","enabled":false,"publish_checks":false}`
	require.JSONEq(t, receipt, mcpStructuredResult(t, modern(writer, tool, args, http.StatusOK)))
	exec(`UPDATE data_sources SET proof_enabled=true, proof_checks_enabled=true WHERE id=18453`)
	require.JSONEq(t, receipt, mcpStructuredResult(t, legacy(machine, tool, args, http.StatusOK)))
	exec(`UPDATE data_sources SET proof_enabled=true, proof_checks_enabled=true WHERE id=18453`)
	rest(t, http.MethodGet, route, writer, "", http.StatusForbidden)
	rest(t, http.MethodPut, route, writer, disable, http.StatusForbidden)
	var enabledAfterDeniedWrite bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT proof_enabled FROM data_sources WHERE id=18453`).Scan(&enabledAfterDeniedWrite))
	require.True(t, enabledAfterDeniedWrite)
	require.Len(t, audit.actors, startAudit+2)
	exec(`
INSERT INTO permissions (resource,action) VALUES ('datasources','read'),('pipelines','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 18453,id FROM permissions WHERE resource='datasources' AND action='read';
INSERT INTO role_permissions (role_id,permission_id) SELECT 18454,id FROM permissions WHERE resource='pipelines' AND action='read';
`)
	check(rest(t, http.MethodPut, route, writer, disable, http.StatusOK))
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker"), model.UserEventActor("member")}, audit.actors[startAudit:])

	var localEnabled, localChecks, foreignEnabled, foreignChecks bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT proof_enabled,proof_checks_enabled FROM data_sources WHERE id=18453`).Scan(&localEnabled, &localChecks))
	require.NoError(t, db.QueryRow(t.Context(), `SELECT proof_enabled,proof_checks_enabled FROM data_sources WHERE id=18454`).Scan(&foreignEnabled, &foreignChecks))
	require.False(t, localEnabled || localChecks)
	require.True(t, foreignEnabled && foreignChecks)
}
