package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkCompletionCatalog(t *testing.T, db *pgxpool.Pool, user, machine string, request func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	const runs = "/organizations/first/projects/visible/environments/catalog-qa/runs"
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id IN (131,132,133);
DELETE FROM pipeline_artifact_deliveries WHERE producer_attempt_slug='retained' AND project_environment_id=71;
DELETE FROM data_sources WHERE id IN (151,152);
DELETE FROM credentials WHERE id IN (151,152);
`)
		require.NoError(t, err)
	})
	exec(`
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit)
SELECT 78,11,'completion-target','Synthetic completion target',
       jsonb_set(spec_jsonb,'{metadata,slug}','"completion-target"'),repeat('c',64),'pipelines/completion.json','refs/heads/main',repeat('b',40)
FROM pipeline_specs WHERE id=71;
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
SELECT 78,project_id,slug,spec_jsonb,spec_hash FROM pipeline_specs WHERE id=78;
UPDATE pipeline_specs SET current_version_id=78 WHERE id=78;
INSERT INTO pipeline_references (project_id,slug,name,current_version_id) VALUES (11,'completion-target','Synthetic completion target',78);
INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
    pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_count,step_slug,started_at,ended_at,timeline)
VALUES (11,71,78,repeat('c',64),'v1','completion-target','connected-child','catalog-qa','succeeded',25,1,'read-orders',now(),now(),'{}');
INSERT INTO pipeline_run_logical_closures (organization_id,project_environment_id,root_run_slug,final_attempt_run_slug,status,decision_reason)
VALUES (10,71,'retained','retained','failed','terminal_failure') ON CONFLICT DO NOTHING;
INSERT INTO pipeline_triggers (id,project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,revision,
    version_policy,created_by_actor_type,updated_by_actor_type,completion_config) VALUES
    (131,11,71,78,'completion-target','retained-trigger','Completion trigger','completion',true,4,'latest_deployed','system','system',
     '{"upstream_pipeline_slug":"catalog","condition":"final_failure","execution_grant_enabled":false}'),
    (132,11,71,78,'completion-target','recreated-trigger','Recreated trigger','completion',true,2,'latest_deployed','system','system',
     '{"upstream_pipeline_slug":"catalog","condition":"final_failure","execution_grant_enabled":false}');
INSERT INTO pipeline_completion_snapshots (organization_id,project_environment_id,closure_id,trigger_id,trigger_revision,trigger_slug,
    root_run_slug,final_attempt_run_slug,downstream_pipeline_slug,trigger_configuration,causal_depth,state,decision_reason,child_run_slug,completed_at)
SELECT 10,71,closure.id,e.trigger_id,e.revision,e.trigger_slug,'retained','retained','completion-target',
       jsonb_build_object('pipeline_id',e.pipeline_id,'completion_config',jsonb_build_object('condition','final_failure')),
       1,e.state,e.reason,e.child_slug,now()
FROM pipeline_run_logical_closures closure CROSS JOIN (VALUES
    (131,4,'retained-trigger',78,'accepted',NULL,'connected-child'),
    (131,2,'retained-trigger',78,'refused','trigger_disabled',NULL),
    (131,1,'retained-trigger',9178,'refused','deployment_missing',NULL),
    (9132,2,'recreated-trigger',78,'refused','trigger_deleted',NULL)
) AS e(trigger_id,revision,trigger_slug,pipeline_id,state,reason,child_slug)
WHERE closure.project_environment_id=71 AND closure.root_run_slug='retained';
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (131,10,'Completion run reader','completion-run-reader'),(132,10,'Completion trigger reader','completion-trigger-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('pipeline_triggers','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 131,id FROM permissions WHERE (resource,action)=('pipelines','read')
UNION ALL SELECT 132,id FROM permissions WHERE (resource,action)=('pipeline_triggers','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,a.member_id,a.api_key_id,131,'resource','runs',r.id
FROM pipeline_runs r CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) a(member_id,api_key_id)
WHERE r.project_environment_id=71 AND r.run_slug='retained';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,132,'resource','pipelines',78),(10,NULL,15,132,'resource','pipelines',78);
`)
	for _, token := range []string{user, machine} {
		for _, route := range []string{"/completion", "/connected"} {
			visible := request(t, http.MethodGet, runs+"/retained"+route, token, "", http.StatusOK)
			require.Contains(t, visible, "retained")
			require.NotContains(t, visible, "connected-child")
			require.NotContains(t, visible, "retained-trigger")
			request(t, http.MethodGet, runs+"/connected-child"+route, token, "", http.StatusForbidden)
			request(t, http.MethodGet, strings.Replace(runs, "/first/", "/second/", 1)+"/foreign-run"+route, token, "", http.StatusUnauthorized)
		}
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,a.member_id,a.api_key_id,131,'resource','runs',r.id
FROM pipeline_runs r CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) a(member_id,api_key_id)
WHERE r.project_environment_id=71 AND r.run_slug='connected-child';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,131,'resource','pipelines',78),(10,NULL,15,131,'resource','pipelines',78);
`)
	for _, token := range []string{user, machine} {
		for _, route := range []string{"/completion", "/connected"} {
			visible := request(t, http.MethodGet, runs+"/retained"+route, token, "", http.StatusOK)
			require.Contains(t, visible, `"child_run_slug":"connected-child"`)
			require.NotContains(t, visible, "trigger_disabled")
			require.NotContains(t, visible, "recreated-trigger")
		}
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,132,'resource','pipeline_triggers',131),(10,NULL,15,132,'resource','pipeline_triggers',131),
       (10,19,NULL,132,'resource','pipeline_triggers',132),(10,NULL,15,132,'resource','pipeline_triggers',132);
`)
	for _, token := range []string{user, machine} {
		for _, route := range []string{"/completion", "/connected"} {
			visible := request(t, http.MethodGet, runs+"/retained"+route, token, "", http.StatusOK)
			require.Contains(t, visible, `"child_run_slug":"connected-child"`)
			require.Contains(t, visible, "trigger_disabled")
			require.NotContains(t, visible, "deployment_missing")
			require.NotContains(t, visible, "recreated-trigger")
		}
	}
	const receipt = "12345678-4321-4567-8000-0123456789ab"
	exec(`
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
    (151,10,'completion-artifact-key','static_secret','ftp','active','synthetic-test-bytes'::bytea),
    (152,10,'completion-replacement-key','static_secret','ftp','active','synthetic-test-bytes'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (151,10,151,'artifact-source','Synthetic artifact source','ftp','{}',true);
INSERT INTO pipeline_compiled_plans (project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization)
VALUES (11,'catalog','fixture-compiled',repeat('a',64),1,'{}'::bytea);
INSERT INTO pipeline_deployment_resolutions (project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization)
VALUES (11,71,'catalog','fixture-compiled','fixture-resolution','{"targets":[{"role":"sink","step":"deliver","data_source":"artifact-source"}]}'::bytea);
INSERT INTO pipeline_sink_effects (project_environment_id,run_slug,sink_step_slug,idempotency_key,idempotency_class,replay_method,replay_decision,state,succeeded_at)
VALUES (71,'retained','deliver','fixture-effect','deduplicated_by_ledger','effect_ledger','fixture','succeeded',now());
INSERT INTO pipeline_artifact_deliveries (id,organization_id,project_id,project_environment_id,producer_attempt_slug,
    sink_step_slug,effect_key,producer_version_id,deployment_id,deployment_resolution_digest,write_query_id,write_query_updated_at,
    data_source_id,source_config_digest,credential_id,credential_updated_at,final_path,staging_path,size_bytes,sha256,
    publish_request_id,submitted_at,submission_token,permit_spent_at,confirmed_at,storage_kind,artifact_format)
VALUES ('` + receipt + `',10,11,71,'retained','deliver','fixture-effect',71,71,'fixture-resolution',1,now(),
    151,'fixture-config',151,now(),'/fixture-private/orders-` + receipt + `.csv','/fixture-private/staging.csv',10,repeat('a',64),
    '12345678-4321-4567-8000-0123456789ac',now(),'12345678-4321-4567-8000-0123456789ad',now(),now(),'ftp','csv');
INSERT INTO roles (id,organization_id,name,slug) VALUES (133,10,'Artifact source reader','completion-source-reader');
INSERT INTO permissions (resource,action) VALUES ('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 133,id FROM permissions WHERE (resource,action)=('datasources','read');
`)
	for _, token := range []string{user, machine} {
		require.NotContains(t, request(t, http.MethodGet, runs+"/retained/completion", token, "", http.StatusOK), receipt)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,133,'resource','datasources',151),(10,NULL,15,133,'resource','datasources',151);
`)
	for _, token := range []string{user, machine} {
		for _, route := range []string{"/completion", "/connected"} {
			visible := request(t, http.MethodGet, runs+"/retained"+route, token, "", http.StatusOK)
			require.Contains(t, visible, receipt)
			require.Contains(t, visible, "orders-"+receipt+".csv")
			require.NotContains(t, visible, "fixture-private")
		}
	}
	exec(`
UPDATE data_sources SET slug='retired-artifact-source',deleted_at=now() WHERE id=151;
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (152,10,152,'artifact-source','Replacement artifact source','ftp','{}',true);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,133,'resource','datasources',152),(10,NULL,15,133,'resource','datasources',152);
`)
	for _, token := range []string{user, machine} {
		require.NotContains(t, request(t, http.MethodGet, runs+"/retained/completion", token, "", http.StatusOK), receipt)
	}
}
