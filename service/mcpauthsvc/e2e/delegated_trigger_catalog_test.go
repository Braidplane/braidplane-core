package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
)

type unavailableWebhookSecret struct {
	pipelinewebhooksvc.SecretResolver
}

func newWebhookCatalog(t *testing.T, txm postgres.TransactionManager, producer pipelinewebhooksvc.Producer, executor pipelinewebhooksvc.PipelineExecutor, cipher crypto.CredentialCipher) *pipelinewebhooksvc.Service {
	t.Helper()
	svc, err := pipelinewebhooksvc.New(txm, pipelinewebhooks.New(), unavailableWebhookSecret{}, producer, executor, cipher, clock.New(), testutil.FakeRunSucceededNotifier{})
	require.NoError(t, err)
	return svc
}

func checkTriggerCatalog(t *testing.T, db *pgxpool.Pool, user, machine, native string, request func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	const (
		org        = "/organizations/first"
		foreign    = "/organizations/second"
		triggers   = "/projects/visible/environments/catalog-qa/pipeline-triggers"
		webhook    = triggers + "/synthetic-webhook"
		deliveries = webhook + "/deliveries"
		completion = triggers + "/synthetic-completion"
		fires      = triggers + "/synthetic-schedule/fires"
	)
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (121,122)`)
		require.NoError(t, err)
	})
	exec(`
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO pipeline_triggers (id,project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,revision,
    version_policy,receiver_id,webhook_verification_strategy,webhook_input_mappings,created_by_actor_type,updated_by_actor_type) VALUES
    (121,11,71,71,'catalog','synthetic-webhook','Local webhook','webhook',true,2,'latest_deployed','local-receiver','hmac_sha256','[]','system','system'),
    (123,21,73,73,'catalog','synthetic-webhook','Foreign webhook','webhook',true,2,'latest_deployed','foreign-receiver','hmac_sha256','[]','system','system');
INSERT INTO pipeline_triggers (id,project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,revision,
    version_policy,schedule_cron,schedule_timezone,schedule_misfire_policy,schedule_preflight_lead_minutes,created_by_actor_type,updated_by_actor_type)
VALUES (124,11,71,71,'catalog','synthetic-schedule','Local schedule','schedule',true,2,'latest_deployed','0 0 * * *','UTC','skip',5,'system','system');
INSERT INTO pipeline_schedule_fires (project_environment_id,pipeline_trigger_id,fire_slug,trigger_revision,pipeline_slug,version_policy,
    schedule_cron,schedule_timezone,schedule_misfire_policy,scheduled_fire_at,actual_fire_at,misfire_result,status,error_summary)
VALUES (71,124,'retained-fire',1,'catalog','latest_deployed','0 0 * * *','UTC','skip','2026-01-01 00:00:00Z','2026-01-01 00:00:01Z','on_time','failed','synthetic-fire-diagnostic');
INSERT INTO pipeline_schedule_preflights (pipeline_trigger_id,trigger_revision,scheduled_fire_at,preflight_at,pipeline_slug,diagnostics,completed_at)
VALUES (124,1,'2026-01-01 00:00:00Z','2025-12-31 23:55:00Z','catalog',
    '[{"code":"SOURCE_FAILED","message":"synthetic-preflight-diagnostic","data_source_slug":"private-source"}]','2025-12-31 23:55:01Z');
INSERT INTO pipeline_webhook_deliveries (id,organization_id,project_id,project_environment_id,pipeline_trigger_id,receiver_id,delivery_id,
    payload_digest,payload_size_bytes,key_version,trigger_revision,pipeline_slug,version_policy,run_slug,status,decision_reason,encrypted_envelope,received_at) VALUES
    (121,10,11,71,121,'local-receiver','current-delivery',repeat('a',64),1,1,2,'catalog','latest_deployed','current-run','failed','synthetic-private-diagnostic','synthetic-private-envelope'::bytea,now()),
    (122,10,11,71,121,'local-receiver','earlier-delivery',repeat('a',64),1,1,1,'catalog','latest_deployed','earlier-run','failed',NULL,NULL,now()),
    (123,20,21,73,123,'foreign-receiver','current-delivery',repeat('a',64),1,1,2,'catalog','latest_deployed','foreign-run','failed',NULL,NULL,now());
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (121,10,'Trigger reader','trigger-reader'),(122,10,'Completion reader','completion-reader');
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','read'),('pipelines','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 121,id FROM permissions WHERE (resource,action)=('pipeline_triggers','read');
INSERT INTO role_permissions (role_id,permission_id) SELECT 122,id FROM permissions WHERE (resource,action)=('pipelines','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,121,'resource','pipelines',71),(10,NULL,15,121,'resource','pipelines',71);
`)
	for _, token := range []string{user, machine, native} {
		require.Contains(t, request(t, http.MethodGet, org+webhook, token, "", http.StatusOK), "Local webhook")
		request(t, http.MethodGet, org+triggers, token, "", http.StatusForbidden)
		current := request(t, http.MethodGet, org+deliveries, token, "", http.StatusOK)
		require.Contains(t, current, "current-delivery")
		require.NotContains(t, current, "earlier-delivery")
		current = request(t, http.MethodGet, org+deliveries+"/current-delivery", token, "", http.StatusOK)
		require.NotContains(t, current, "synthetic-private")
		request(t, http.MethodGet, org+deliveries+"/earlier-delivery", token, "", http.StatusForbidden)
	}
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, org+fires, token, "", http.StatusForbidden)
	}
	nativeFires := request(t, http.MethodGet, org+fires, native, "", http.StatusOK)
	require.Contains(t, nativeFires, "synthetic-fire-diagnostic")
	require.Contains(t, nativeFires, "synthetic-preflight-diagnostic")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,121,'resource','pipeline_triggers',121),(10,NULL,15,121,'resource','pipeline_triggers',121),
       (10,19,NULL,121,'project','projects',11),(10,NULL,15,121,'project','projects',11);
`)
	for _, token := range []string{user, machine} {
		require.Contains(t, request(t, http.MethodGet, org+deliveries, token, "", http.StatusOK), "earlier-delivery")
		request(t, http.MethodGet, org+deliveries+"/earlier-delivery", token, "", http.StatusOK)
		request(t, http.MethodGet, foreign+deliveries+"/current-delivery", token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, org+deliveries+"/current-delivery/replay", token, `{}`, http.StatusForbidden)
		history := request(t, http.MethodGet, org+fires, token, "", http.StatusOK)
		require.Contains(t, history, "retained-fire")
		require.Contains(t, history, `"diagnostics":[]`)
		require.NotContains(t, history, "private-source")
		require.NotContains(t, history, "synthetic-fire-diagnostic")
		require.NotContains(t, history, "synthetic-preflight-diagnostic")
		request(t, http.MethodGet, foreign+fires, token, "", http.StatusUnauthorized)
	}
	exec(`
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES (74,11,'upstream','Synthetic upstream','{}','pipelines/upstream.json','refs/heads/main',repeat('b',40));
INSERT INTO pipeline_triggers (id,project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,version_policy,
    created_by_actor_type,updated_by_actor_type,completion_config) VALUES
    (122,11,71,71,'catalog','synthetic-completion','Local completion','completion','latest_deployed','system','system',
     '{"upstream_pipeline_slug":"upstream","condition":"success","execution_grant_enabled":false}');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,122,'resource','pipelines',71),(10,NULL,15,122,'resource','pipelines',71);
`)
	for _, token := range []string{user, machine, native} {
		request(t, http.MethodGet, org+completion, token, "", http.StatusForbidden)
		request(t, http.MethodGet, org+triggers, token, "", http.StatusForbidden)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,122,'resource','pipelines',74),(10,NULL,15,122,'resource','pipelines',74);
`)
	for _, token := range []string{user, machine, native} {
		require.Contains(t, request(t, http.MethodGet, org+completion, token, "", http.StatusOK), "upstream")
		list := request(t, http.MethodGet, org+triggers, token, "", http.StatusOK)
		require.Contains(t, list, "Local webhook")
		require.Contains(t, list, "Local completion")
		require.NotContains(t, list, "Foreign webhook")
	}
}
