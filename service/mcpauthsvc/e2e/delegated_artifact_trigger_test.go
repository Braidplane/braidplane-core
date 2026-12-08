package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func checkArtifactTriggerActivation(t *testing.T, db *pgxpool.Pool, user, machine, native, consumerHash string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/artifact-deployment-qa/pipeline-triggers"
	const trigger = "authorized-artifact-handoff"
	const producer = "/organizations/first/projects/visible/environments/artifact-deployment-qa/pipelines/artifact-deployment-producer:execute"
	const createOperation, updateOperation = "createPipelineTrigger", "updatePipelineTrigger"
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `
DELETE FROM pipeline_completion_snapshots WHERE project_environment_id=4001;
DELETE FROM pipeline_artifact_deliveries WHERE project_environment_id=4001;
DELETE FROM pipeline_triggers WHERE project_environment_id=4001;
DELETE FROM pipeline_run_logical_closures WHERE project_environment_id=4001;
DELETE FROM pipeline_runs WHERE project_environment_id=4001;
`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO permissions(resource,action)
VALUES ('pipeline_triggers','create'),('pipeline_triggers','update'),('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 4001,id FROM permissions
 WHERE resource='pipeline_triggers' AND action IN ('create','update')
 UNION ALL SELECT 4003,id FROM permissions WHERE (resource,action)=('queries','execute');
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,4001,'resource','project_environments',4001),(10,NULL,15,4001,'resource','project_environments',4001);
`)

	const common = `"name":"Authorized handoff","type":"completion","enabled":true,
"pipeline_slug":"artifact-deployment-consumer","version_policy":{"mode":"pinned","pinned_version_hash":%q},
"runtime_input_keys":[],"retry_policy":{"enabled":false,"max_attempts":1,"backoff_strategy":"none","initial_delay_seconds":0,
"max_delay_seconds":0,"retryable_failure_kinds":[]},"completion":{"upstream_pipeline_slug":"artifact-deployment-producer",
"condition":"success","execution_grant_enabled":true,"artifact_handoff":{"upstream_sink_step_slug":"write","downstream_query_step_slug":"read"}}`
	create := fmt.Sprintf(`{"slug":%q,`+common+`}`, trigger, consumerHash)
	update := fmt.Sprintf(`{`+common+`}`, consumerHash)
	createArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"artifact-deployment-qa"},"body":%s}`, create)
	updateArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"artifact-deployment-qa","pipeline_trigger_slug":%q},"body":%s}`, trigger, update)
	userHash := oauthflow.HashState(user)
	userCreateScope := authorization.StandingArtifactTriggerScopeKey(authorization.SourceDelegatedUser, createOperation)
	require.NotEmpty(t, userCreateScope)
	exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys=array_remove(g.operation_scope_keys,$2)
 FROM mcp_oauth_credentials c WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, userHash, userCreateScope)
	require.Contains(t, request(t, http.MethodPost, path, user, create, http.StatusForbidden), "QUEUED_DELEGATION_DENIED")
	requireMCPErrorCode(t, modern(user, "create_pipeline_trigger", createArgs, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys=array_append(g.operation_scope_keys,$2)
 FROM mcp_oauth_credentials c WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, userHash, userCreateScope)

	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4003 AND member_id=19 AND target_id=4003`)
	denied := request(t, http.MethodPost, path, user, create, http.StatusBadRequest)
	require.Contains(t, denied, "VALIDATION_FAILED")
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES(10,19,4003,'resource','queries',4003)`)

	origin := func(token, operation, scope string) {
		t.Helper()
		var exact bool
		require.NoError(t, db.QueryRow(ctx, `SELECT EXISTS (
 SELECT 1 FROM pipeline_trigger_delegations d
 JOIN pipeline_triggers tr ON (tr.id,tr.revision)=(d.pipeline_trigger_id,d.trigger_revision)
 JOIN mcp_oauth_grants g ON (g.issuer,g.audience)=(d.issuer,d.audience)
   AND (g.grant_id=d.user_grant_id OR g.machine_client_id=d.machine_client_id)
 JOIN mcp_oauth_credentials c ON c.grant_id=g.grant_id
 WHERE tr.project_environment_id=4001 AND tr.slug=$1 AND tr.enabled
   AND d.operation=$2 AND d.operation_scope_key=$3 AND c.credential_hash=$4
 )`, trigger, operation, scope, oauthflow.HashState(token)).Scan(&exact))
		require.True(t, exact)
	}
	require.Contains(t, mcpStructuredResult(t, modern(user, "create_pipeline_trigger", createArgs, http.StatusOK)), `"enabled":true`)
	origin(user, createOperation, userCreateScope)
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
 SELECT 10,actor.member,actor.key,4001,'resource','pipeline_triggers',tr.id FROM pipeline_triggers tr
 CROSS JOIN (VALUES(19,NULL::bigint),(NULL::bigint,15)) actor(member,key)
 WHERE tr.project_environment_id=4001 AND tr.slug=$1`, trigger)
	require.Contains(t, mcpStructuredResult(t, legacy(machine, "update_pipeline_trigger", updateArgs, http.StatusOK)), `"enabled":true`)
	origin(machine, updateOperation, authorization.StandingArtifactTriggerScopeKey(authorization.SourceDelegatedMachine, updateOperation))
	require.Contains(t, request(t, http.MethodPut, path+"/"+trigger, user, update, http.StatusOK), `"enabled":true`)
	origin(user, updateOperation, authorization.StandingArtifactTriggerScopeKey(authorization.SourceDelegatedUser, updateOperation))
	require.Contains(t, request(t, http.MethodPost, producer, native,
		`{"run_slug":"native-standing-artifact-producer"}`, http.StatusAccepted), "native-standing-artifact-producer")

	const producerArgs = `{"path":{"project_slug":"visible","environment_slug":"artifact-deployment-qa","pipeline_slug":"artifact-deployment-producer"},"body":{"run_slug":%q}}`
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4003 AND member_id=19 AND target_id=4002`)
	requireMCPErrorCode(t, modern(user, "execute_pipeline", fmt.Sprintf(producerArgs, "producer-without-write-query"),
		http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES(10,19,4003,'resource','queries',4002)`)

	for _, test := range []struct {
		run, token string
		source     authorization.Source
		call       mcpFixtureCall
	}{
		{"modern-delegated-artifact-producer", user, authorization.SourceDelegatedUser, modern},
		{"legacy-delegated-artifact-producer", machine, authorization.SourceDelegatedMachine, legacy},
		{"rest-delegated-artifact-producer", user, authorization.SourceDelegatedUser, nil},
	} {
		if test.call == nil {
			require.Contains(t, request(t, http.MethodPost, producer, test.token,
				fmt.Sprintf(`{"run_slug":%q}`, test.run), http.StatusAccepted), test.run)
		} else {
			require.Contains(t, mcpStructuredResult(t, test.call(test.token, "execute_pipeline",
				fmt.Sprintf(producerArgs, test.run), http.StatusOK)), test.run)
		}
		var jobBound bool
		scope := authorization.DelegationScopeKey(test.source, authorization.OperationPublishPipelineFTPArtifact)
		require.NoError(t, db.QueryRow(ctx, `SELECT EXISTS (
 SELECT 1 FROM river_job job JOIN queued_delegated_authorizations binding ON binding.job_id=job.id
 JOIN mcp_oauth_credentials credentials ON (credentials.grant_id,credentials.credential_hash)=(binding.grant_id,binding.credential_hash)
 WHERE job.args->>'run_slug'=$1 AND job.queue='pipeline_run_delegated_v2'
 AND job.args->'ftp_artifact_producer' @> jsonb_build_object('scope',$2::text,'write_query_id',4002)
 AND credentials.credential_hash=$3
 )`, test.run, scope, oauthflow.HashState(test.token)).Scan(&jobBound))
		require.True(t, jobBound)
	}

	closeProducer := func(run string, delivered bool) (state, reason string, receipt bool) {
		t.Helper()
		exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,
 api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,
 deployment_id,deployment_revision,deployment_resolution_digest)
 SELECT d.project_id,d.project_environment_id,v.id,v.spec_hash,'v1',d.pipeline_slug,$1,'artifact-deployment-qa',
 'running',0,'write','{}',d.id,d.revision,d.current_resolution_digest
 FROM pipeline_deployments d JOIN pipeline_versions v ON v.id=d.current_version_id
 WHERE d.project_environment_id=4001 AND d.pipeline_slug='artifact-deployment-producer'`, run)
		if delivered {
			exec(`INSERT INTO pipeline_sink_effects(project_environment_id,run_slug,sink_step_slug,idempotency_key,
 idempotency_class,replay_method,replay_decision,state)
 VALUES(4001,$1,'write','fixture-effect','none','none','refused','succeeded')`, run)
			exec(`INSERT INTO pipeline_artifact_deliveries(id,organization_id,project_id,project_environment_id,
 producer_attempt_slug,sink_step_slug,effect_key,producer_version_id,deployment_id,deployment_resolution_digest,
 write_query_id,write_query_updated_at,data_source_id,source_config_digest,credential_id,credential_updated_at,final_path,staging_path,
 size_bytes,sha256,publish_request_id,submitted_at,submission_token,permit_spent_at,confirmed_at,storage_kind,artifact_format)
 SELECT gen_random_uuid(),10,11,4001,r.run_slug,'write','fixture-effect',r.pipeline_version_id,r.deployment_id,
 r.deployment_resolution_digest,q.id,q.updated_at,q.data_source_id,qualification.config_digest,
 c.id,c.updated_at,'/qualified-nested/fixture.csv','/qualified-nested/fixture.csv.tmp',
 10,repeat('a',64),gen_random_uuid(),now(),gen_random_uuid(),now(),now(),'ftp','csv'
 FROM pipeline_runs r CROSS JOIN queries q CROSS JOIN credentials c CROSS JOIN braidplane_admin.ftp_artifact_qualifications qualification
 WHERE r.project_environment_id=4001 AND r.run_slug=$1 AND q.id=4002 AND c.id=4001
 AND qualification.project_environment_id=4001 AND qualification.data_source_id=q.data_source_id LIMIT 1`, run)
		}
		exec("UPDATE pipeline_runs SET status='succeeded' WHERE project_environment_id=4001 AND run_slug=$1", run)
		exec(`INSERT INTO pipeline_run_logical_closures(organization_id,project_environment_id,root_run_slug,
 final_attempt_run_slug,status,decision_reason) VALUES(10,4001,$1,$1,'succeeded','succeeded')`, run)
		require.NoError(t, db.QueryRow(ctx, `SELECT state,COALESCE(decision_reason,''),artifact_delivery_id IS NOT NULL
 FROM pipeline_completion_snapshots WHERE project_environment_id=4001 AND root_run_slug=$1 AND trigger_slug=$2`,
			run, trigger).Scan(&state, &reason, &receipt))
		return state, reason, receipt
	}

	state, reason, receipt := closeProducer("artifact-no-receipt", false)
	require.Equal(t, "refused", state)
	require.Equal(t, "artifact_not_delivered", reason)
	require.False(t, receipt)
	state, _, receipt = closeProducer("artifact-valid-receipt", true)
	require.Equal(t, "pending", state)
	require.True(t, receipt)

	exec(`UPDATE mcp_oauth_grants g SET revoked_at=now() FROM mcp_oauth_credentials c
 WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, userHash)
	state, reason, receipt = closeProducer("artifact-revoked-origin", true)
	require.Equal(t, "refused", state)
	require.Equal(t, "authority_revoked", reason)
	require.False(t, receipt)
	request(t, http.MethodPost, producer, native, `{"run_slug":"native-artifact-producer-after-revocation"}`, http.StatusBadRequest)
	var runAccepted bool
	require.NoError(t, db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pipeline_runs
 WHERE project_environment_id=4001 AND run_slug='native-artifact-producer-after-revocation')`).Scan(&runAccepted))
	require.False(t, runAccepted)
}
