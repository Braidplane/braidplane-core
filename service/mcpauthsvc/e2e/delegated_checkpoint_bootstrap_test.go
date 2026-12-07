package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	datasourcee2e "github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkCheckpointBootstrap(t *testing.T, db *pgxpool.Pool, sources datasourcessvc.Service, server *transport.Server, tokens *mcpauthsvc.TokenService, user, machine, readOnly string,
	rest func(*testing.T, string, string, string, string, int) string,
	afterResolve *func(context.Context, model.AuthorizationTarget) error,
) {
	t.Helper()
	params := datasourcee2e.NewPostgresDataSourceParams("checkpoint-bootstrap-source", "Checkpoint bootstrap source")
	params.ConfigJSON = json.RawMessage(`{"host":"queued-schema.example.test","port":5432,"database":"app","ssl_mode":"verify-full"}`)
	_, err := sources.Create(t.Context(), "first", model.SystemEventActor(), params)
	require.NoError(t, err)
	other := datasourcee2e.NewPostgresDataSourceParams("checkpoint-bootstrap-rebound", "Checkpoint rebound source")
	other.ConfigJSON = params.ConfigJSON
	_, err = sources.Create(t.Context(), "first", model.SystemEventActor(), other)
	require.NoError(t, err)
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO environments (id,organization_id,slug,name,protected) VALUES (8201,10,'checkpoint-qa','Checkpoint QA',true);
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (8201,10,11,8201);
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES (8202,11,'checkpoint-fixture','Checkpoint fixture',
  '{"metadata":{"slug":"checkpoint-fixture","name":"Checkpoint fixture"},"steps":[{"kind":"query","slug":"fetch","query":{
    "data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-rows",
    "incremental":{"checkpoint_kind":"watermark","field":"id","ordering":["id"],"dedupe_key":"id"},
    "output_contract":{"name":"rows","representation":"rows","fields":[{"name":"id","type":"integer","required":true}]}}}]}',
  'pipelines/checkpoint-fixture.yml','refs/heads/main',repeat('c',40));
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
  SELECT 8202,project_id,slug,spec_jsonb,repeat('c',64) FROM pipeline_specs WHERE id=8202;
UPDATE pipeline_specs SET current_version_id=8202 WHERE id=8202;
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES (8202,11,'checkpoint-fixture','Checkpoint fixture',8202);
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
  VALUES (8202,11,8201,'checkpoint-fixture',8202,'user','member');
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
  VALUES (8203,'warehouse','Warehouse','postgres',ARRAY['pipeline_source'],8202);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
  SELECT 8201,8203,id,10,11,8202 FROM data_sources WHERE slug='checkpoint-bootstrap-source' AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
  SELECT 8203,id,'fetch-rows','Checkpoint fixture operation',jsonb_build_object('statement',$statement${"type":"postgres","sql":"SELECT 1"}$statement$)
  FROM data_sources WHERE slug='checkpoint-bootstrap-source' AND organization_id=10;
INSERT INTO roles (id,organization_id,name,slug) VALUES
  (8201,10,'Checkpoint initializer','checkpoint-initializer'),(8202,10,'Checkpoint resolver','checkpoint-resolver'),
  (8203,10,'Checkpoint query reader','checkpoint-query-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','update'),('environments','read'),('datasources','read'),('queries','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 8201,id FROM permissions WHERE resource='pipelines' AND action='update';
INSERT INTO role_permissions (role_id,permission_id) SELECT 8202,id FROM permissions WHERE resource IN ('environments','datasources') AND action='read';
INSERT INTO role_permissions (role_id,permission_id) SELECT 8203,id FROM permissions WHERE resource='queries' AND action='read';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
  VALUES (10,8204,NULL,8201,'resource','pipelines',8202),(10,NULL,8204,8201,'resource','pipelines',8202);
`)
	const (
		tool  = "bootstrap_pipeline_checkpoints"
		path  = `"path":{"project_slug":"visible","environment_slug":"checkpoint-qa","pipeline_slug":"checkpoint-fixture"}`
		seed  = `"source_seeds":{"fetch":{"value":9007199254740993}}`
		body  = `{"request_slug":"initial-checkpoint","protected_environment_confirmation":"checkpoint-qa",` + seed + `}`
		args  = `{` + path + `,"body":` + body + `}`
		route = "/organizations/first/projects/visible/environments/checkpoint-qa/pipelines/checkpoint-fixture:bootstrap-checkpoints"
	)
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	requireMCPErrorCode(t, modern(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, rest(t, http.MethodPost, route, user, body, http.StatusForbidden), "PIPELINE_INPUT_FORBIDDEN")

	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
  VALUES (10,8204,NULL,8202,'resource','project_environments',8201);
`)
	requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
  SELECT 10,8204,8202,'resource','data_source_bindings',id FROM data_source_bindings WHERE data_source_ref_id=8203;
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
  VALUES (10,8204,8203,'resource','queries',8203);
`)
	requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
DELETE FROM authorization_scoped_grants WHERE role_id=8203;
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
  SELECT 10,8204,8202,'resource','datasources',id FROM data_sources WHERE organization_id=10 AND slug='checkpoint-bootstrap-source';
`)
	requireMCPErrorCode(t, modern(user, tool, `{`+path+`,"body":{"request_slug":"missing-confirmation",`+seed+`}}`, http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, rest(t, http.MethodPost, route, user, body, http.StatusForbidden), "PIPELINE_INPUT_FORBIDDEN")
	var committed int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_incremental_checkpoints
WHERE pipeline_slug='checkpoint-fixture' AND commit_status='committed'`).Scan(&committed))
	require.Zero(t, committed)
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
  VALUES (10,8204,8203,'resource','queries',8203);
`)
	t.Cleanup(func() { *afterResolve = nil })
	*afterResolve = func(ctx context.Context, target model.AuthorizationTarget) error {
		if target.Kind != "queries" || target.Slug != "fetch-rows" || target.DataSourceSlug != "checkpoint-bootstrap-source" {
			return nil
		}
		*afterResolve = nil
		_, err := db.Exec(ctx, `
UPDATE data_source_bindings SET updated_at=clock_timestamp(), data_source_id=(
    SELECT id FROM data_sources WHERE slug='checkpoint-bootstrap-rebound' AND organization_id=10
) WHERE data_source_ref_id=8203`)
		return err
	}
	requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "CONFLICT")
	require.Nil(t, *afterResolve)
	exec(`
UPDATE data_source_bindings SET updated_at=clock_timestamp(), data_source_id=(
    SELECT id FROM data_sources WHERE slug='checkpoint-bootstrap-source' AND organization_id=10
) WHERE data_source_ref_id=8203`)
	require.JSONEq(t, `{}`, mcpStructuredResult(t, modern(user, tool, args, http.StatusOK)))
	rest(t, http.MethodPost, route, user, body, http.StatusConflict)
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_incremental_checkpoints
WHERE pipeline_slug='checkpoint-fixture' AND commit_status='committed' AND observed_upper_bound->>'value'='9007199254740993'`).Scan(&committed))
	require.Equal(t, 1, committed)
}
