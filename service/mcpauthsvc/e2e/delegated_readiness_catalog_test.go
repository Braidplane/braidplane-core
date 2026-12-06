package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkReadinessCatalog(t *testing.T, db *pgxpool.Pool, user, machine, native string, request func(*testing.T, string, string, string, string, int) string, server *transport.Server, tokens *mcpauthsvc.TokenService) {
	t.Helper()
	const project = "/organizations/first/projects/readiness-project"
	const spec = `{"metadata":{"slug":"invoice-ready","name":"Readiness fixture"},"steps":[{"kind":"query","slug":"read-orders","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO projects (id,organization_id,name,slug) VALUES (18140,10,'Readiness fixture','readiness-project');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (18140,10,18140,71);
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (18140,10,'Readiness project reader','readiness-case-project'),
    (18141,10,'Readiness source reader','readiness-case-source'),
    (18142,10,'Readiness operation reader','readiness-case-operation');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('projects','read'),
    ('environments','read'),('datasources','read'),('queries','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 18140,id FROM permissions
    WHERE (resource,action) IN (('pipelines','read'),('projects','read'),('environments','read'))
UNION ALL SELECT 18141,id FROM permissions WHERE (resource,action)=('datasources','read')
UNION ALL SELECT 18142,id FROM permissions WHERE (resource,action)=('queries','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,18140,'project','projects',18140),(10,NULL,15,18140,'project','projects',18140);
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload)
VALUES (18140,10,'readiness-case-key','static_secret','postgres','active','synthetic-secret'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (18140,10,18140,'readiness-source','Readiness fixture source','postgres','{"host":"readiness.example.test","port":5432,"database":"fixture"}',true);
INSERT INTO queries (id,data_source_id,slug,name,data)
VALUES (18140,18140,'fetch-orders','Readiness fixture operation',jsonb_build_object('statement',$statement${"type":"postgres","sql":"SELECT 12345"}$statement$));
`)
	exec(`INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit)
VALUES (18140,18140,'invoice-ready','Readiness fixture',$1,repeat('a',64),'pipelines/readiness.json','refs/heads/main',repeat('b',40));`, spec)
	exec(`INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
VALUES (18140,18140,'invoice-ready',$1,repeat('a',64));`, spec)
	exec(`
UPDATE pipeline_specs SET current_version_id=18140 WHERE id=18140;
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id)
VALUES (18140,18140,'invoice-ready','Readiness fixture',18140);
INSERT INTO data_source_refs (id,pipeline_spec_id,slug,name,data_source_type,required_capabilities)
VALUES (18140,18140,'warehouse','Readiness fixture reference','postgres',ARRAY['pipeline_source']);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
VALUES (18140,10,18140,18140,18140,18140,18140);
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), "DELETE FROM authorization_scoped_grants WHERE role_id IN (18140,18141,18142)")
		require.NoError(t, err)
	})
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	callReadiness := func(token, name, args string) string {
		if token == machine {
			return legacy(token, name, args, http.StatusOK)
		}
		return modern(token, name, args, http.StatusOK)
	}
	targets := []struct{ path, tool, args string }{
		{project + "/readiness", "get_project_readiness", `{"path":{"project_slug":"readiness-project"}}`},
		{project + "/pipelines/invoice-ready/readiness", "get_pipeline_readiness", `{"path":{"project_slug":"readiness-project","pipeline_slug":"invoice-ready"}}`},
	}
	assertDenied := func() {
		t.Helper()
		for _, token := range []string{user, machine} {
			for _, target := range targets {
				request(t, http.MethodGet, target.path, token, "", http.StatusForbidden)
				require.Contains(t, callReadiness(token, target.tool, target.args), "AUTH_FORBIDDEN")
			}
		}
	}
	assertDenied()
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,18141,'organization','organizations',10),(10,NULL,15,18141,'organization','organizations',10);`)
	assertDenied()
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,18142,'resource','queries',18140),(10,NULL,15,18142,'resource','queries',18140);`)
	for _, target := range targets {
		for _, token := range []string{user, machine, native} {
			ready := request(t, http.MethodGet, target.path, token, "", http.StatusOK)
			require.Contains(t, ready, "catalog-qa")
			require.NotContains(t, ready, "SELECT 12345")
			if token != native {
				require.JSONEq(t, ready, mcpStructuredResult(t, callReadiness(token, target.tool, target.args)))
				request(t, http.MethodGet, strings.Replace(target.path, "/readiness-project", "/hidden", 1), token, "", http.StatusForbidden)
				request(t, http.MethodGet, strings.Replace(target.path, "/first/", "/second/", 1), token, "", http.StatusUnauthorized)
			}
		}
	}
	exec("DELETE FROM authorization_scoped_grants WHERE role_id=18142")
	assertDenied()
}
