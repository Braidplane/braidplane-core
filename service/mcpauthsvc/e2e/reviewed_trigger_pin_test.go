package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func checkReviewedTriggerPinUpdates(t *testing.T, db *pgxpool.Pool, writer, machine, compiled string, preview api.PipelineDeploymentPreview,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy triggerUpdateCall,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES(206,10,'Reviewed trigger editor','reviewed-trigger-editor');
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','update'),('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 206,id FROM permissions
 WHERE (resource,action) IN (('pipeline_triggers','update'),('pipelines','execute'));
INSERT INTO pipeline_triggers (
    project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,version_policy,
    schedule_cron,schedule_timezone,schedule_misfire_policy,receiver_id,webhook_verification_strategy,webhook_input_mappings,
    created_by_actor_type,updated_by_actor_type
) VALUES
 (11,71,71,'catalog','reviewed-pin-rest','Review REST','schedule','latest_deployed','0 6 * * *','UTC','skip',NULL,NULL,NULL,'system','system'),
 (11,71,71,'catalog','reviewed-pin-modern','Review MCP','schedule','latest_deployed','0 6 * * *','UTC','skip',NULL,NULL,NULL,'system','system'),
 (11,71,71,'catalog','reviewed-pin-legacy','Review webhook','webhook','latest_deployed',NULL,NULL,NULL,
    'reviewed_pin_fixture_receiver_1234567890','hmac_sha256','[]','system','system');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,19,NULL,206,'resource','pipeline_triggers',id FROM pipeline_triggers WHERE project_environment_id=71 AND slug IN ('reviewed-pin-rest','reviewed-pin-modern')
UNION ALL SELECT 10,NULL,15,206,'resource','pipeline_triggers',id FROM pipeline_triggers WHERE project_environment_id=71 AND slug='reviewed-pin-legacy'
UNION ALL SELECT 10,19,NULL,206,'resource','pipelines',71
UNION ALL SELECT 10,NULL,15,206,'resource','pipelines',71;
WITH credential AS (
    INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES (10,'reviewed-pin-fixture-key','static_secret','pipeline_webhook','active','synthetic'::bytea) RETURNING id
)
INSERT INTO pipeline_webhook_secret_versions (organization_id,project_id,pipeline_trigger_id,credential_id,key_version)
SELECT 10,11,pt.id,c.id,1 FROM pipeline_triggers pt CROSS JOIN credential c
WHERE pt.project_environment_id=71 AND pt.slug='reviewed-pin-legacy';`)
	t.Cleanup(func() {
		cleanup := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanup, `
DELETE FROM authorization_scoped_grants WHERE role_id=206;
DELETE FROM roles WHERE id=206;
DELETE FROM pipeline_triggers WHERE project_environment_id=71 AND slug LIKE 'reviewed-pin-%';
DELETE FROM credentials WHERE organization_id=10 AND slug='reviewed-pin-fixture-key';`)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM pipeline_deployment_resolutions WHERE project_environment_id=71 AND compiled_digest=$1 AND trigger_only`, compiled)
		require.NoError(t, err)
	})
	const path = "/organizations/first/projects/visible/environments/catalog-qa/pipeline-triggers/"
	const tool = "update_pipeline_trigger"
	args := func(trigger, body string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":%q},"body":%s}`, trigger, body)
	}
	operation := func(kind, config, revision string) string {
		return fmt.Sprintf(`{"name":"Reviewed pin","type":%q,"enabled":true,"pipeline_slug":"catalog",
"version_policy":{"mode":"pinned","pinned_version_hash":%q},"runtime_input_keys":[],
"retry_policy":{"enabled":false,"max_attempts":1,"backoff_strategy":"none","initial_delay_seconds":0,"max_delay_seconds":0,"retryable_failure_kinds":[]},
"reviewed_pin":{"compiled_plan_digest":%q,"preview_digest":%q,"deployment_revision":%s},%s}`,
			kind, preview.CandidateSpecHash, compiled, preview.PreviewDigest, revision, config)
	}
	const schedule = `"schedule":{"cron":"0 6 * * *","timezone":"UTC","misfire_policy":"skip"}`
	const webhook = `"webhook":{"input_mappings":[]}`
	stale := operation("schedule", schedule, fmt.Sprint(preview.DeploymentRevision+1))
	require.Contains(t, request(t, http.MethodPut, path+"reviewed-pin-rest", writer, stale, http.StatusConflict),
		"PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	requireMCPErrorCode(t, modern(writer, tool, args("reviewed-pin-modern", stale), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")

	rest := operation("schedule", schedule, fmt.Sprint(preview.DeploymentRevision))
	numeric := fmt.Sprintf("%de0", preview.DeploymentRevision)
	modernBody := operation("schedule", schedule, numeric)
	legacyBody := operation("webhook", webhook, numeric)
	require.Contains(t, request(t, http.MethodPut, path+"reviewed-pin-rest", writer, rest, http.StatusOK), preview.CandidateSpecHash)
	require.Contains(t, mcpStructuredResult(t, modern(writer, tool, args("reviewed-pin-modern", modernBody), http.StatusOK)), preview.CandidateSpecHash)
	require.Contains(t, mcpStructuredResult(t, legacy(machine, tool, args("reviewed-pin-legacy", legacyBody), http.StatusOK)),
		"reviewed_pin_fixture_receiver_1234567890")

	var matched, distinctResolutions int
	require.NoError(t, db.QueryRow(ctx, `
SELECT count(*), count(DISTINCT r.digest)
FROM pipeline_triggers pt
JOIN pipeline_trigger_delegations d ON (d.pipeline_trigger_id,d.trigger_revision)=(pt.id,pt.revision)
JOIN pipeline_deployments deployment ON deployment.id=d.pinned_deployment_id AND deployment.project_environment_id=pt.project_environment_id
JOIN pipeline_deployment_resolutions r ON r.digest=d.pinned_resolution_digest AND r.project_environment_id=pt.project_environment_id
WHERE pt.project_environment_id=71 AND pt.slug LIKE 'reviewed-pin-%' AND pt.enabled AND pt.revision=2
    AND d.pinned_deployment_revision=$1 AND deployment.revision=$1 AND deployment.current_version_id<>pt.pinned_pipeline_version_id
    AND r.trigger_only AND r.compiled_digest=$2
    AND NOT EXISTS (SELECT 1 FROM pipeline_deployment_version_pins history WHERE history.pipeline_version_id=pt.pinned_pipeline_version_id)
    AND ((pt.trigger_type='schedule' AND d.user_grant_id IS NOT NULL AND d.machine_client_id IS NULL AND d.operation_scope_key=$3)
        OR (pt.trigger_type='webhook' AND d.machine_client_id IS NOT NULL AND d.user_grant_id IS NULL AND d.operation_scope_key=$4))`,
		preview.DeploymentRevision, compiled,
		authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationConfirmPipelineTriggerPin),
		authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, authorization.OperationConfirmPipelineTriggerPin),
	).Scan(&matched, &distinctResolutions))
	require.Equal(t, 3, matched)
	require.Equal(t, 1, distinctResolutions)

	for _, item := range []struct {
		trigger slug.Slug
		revoke  string
	}{
		{"reviewed-pin-rest", `UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=(
SELECT d.user_grant_id FROM pipeline_trigger_delegations d JOIN pipeline_triggers pt ON pt.id=d.pipeline_trigger_id WHERE pt.project_environment_id=71 AND pt.slug=$1)`},
		{"reviewed-pin-legacy", `UPDATE mcp_oauth_machine_clients SET revoked_at=now() WHERE client_id=(
SELECT d.machine_client_id FROM pipeline_trigger_delegations d JOIN pipeline_triggers pt ON pt.id=d.pipeline_trigger_id WHERE pt.project_environment_id=71 AND pt.slug=$1)`},
	} {
		target := authorization.StandingTriggerTarget{Org: "first", Project: "visible", Environment: "catalog-qa", Pipeline: "catalog", Trigger: item.trigger, Revision: 2}
		require.ErrorIs(t, postgres.NewTransactionManager(db).RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			if _, err := authorization.CheckStandingTriggerDelegation(ctx, tx, target); err != nil {
				return err
			}
			updated, err := tx.Exec(ctx, item.revoke, item.trigger)
			if err != nil {
				return err
			}
			require.EqualValues(t, 1, updated.RowsAffected())
			_, err = authorization.CheckStandingTriggerDelegation(ctx, tx, target)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			return err
		}), authorization.ErrQueuedAuthorityLost)
	}
}
