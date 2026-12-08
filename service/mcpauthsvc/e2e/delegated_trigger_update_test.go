package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
)

type triggerUpdateCall func(string, string, string, int) string

func checkDisabledTriggerUpdates(t *testing.T, db *pgxpool.Pool, reader, writer, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, call, legacyCall triggerUpdateCall,
) {
	t.Helper()
	const (
		path       = "/organizations/first/projects/visible/environments/catalog-qa/pipeline-triggers/"
		tool       = "update_pipeline_trigger"
		base       = `"enabled":false,"pipeline_slug":"catalog","version_policy":{"mode":"latest_deployed"},"runtime_input_keys":[],"retry_policy":{"enabled":false,"max_attempts":1,"backoff_strategy":"none","initial_delay_seconds":0,"max_delay_seconds":0,"retryable_failure_kinds":[]}`
		schedule   = `{"name":"Updated schedule","type":"schedule",` + base + `,"schedule":{"cron":"0 6 * * *","timezone":"UTC","misfire_policy":"skip"}}`
		webhook    = `{"name":"Updated webhook","type":"webhook",` + base + `,"webhook":{"input_mappings":[]}}`
		completion = `{"name":"Updated completion","type":"completion",` + base + `,"completion":{"upstream_pipeline_slug":"upstream","condition":"success","execution_grant_enabled":false}}`
	)
	args := func(trigger, body string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":%q},"body":%s}`, trigger, body)
	}
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (3981,3982)`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES
 (3981,10,'Exact trigger editor','trigger-editor'),(3982,10,'Selected trigger target executor','trigger-target-executor');
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','update'),('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3981,id FROM permissions WHERE (resource,action)=('pipeline_triggers','update')
 UNION ALL SELECT 3982,id FROM permissions WHERE (resource,action)=('pipelines','execute');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3981,'resource','pipeline_triggers',121),(10,19,NULL,3981,'resource','pipeline_triggers',122),
 (10,NULL,15,3981,'resource','pipeline_triggers',124);`)
	request(t, http.MethodPut, path+"synthetic-webhook", writer, webhook, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("synthetic-webhook", webhook), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(machine, tool, args("synthetic-schedule", schedule), http.StatusOK), "AUTH_FORBIDDEN")
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3982,'resource','pipelines',71),(10,NULL,15,3982,'resource','pipelines',71);`)
	request(t, http.MethodPut, path+"synthetic-webhook", reader, webhook, http.StatusForbidden)
	requireMCPErrorCode(t, call(reader, tool, args("synthetic-webhook", webhook), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPut, path+"synthetic-schedule", writer, schedule, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("synthetic-schedule", schedule), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPut, strings.Replace(path, "/first/", "/second/", 1)+"synthetic-webhook", writer, webhook, http.StatusUnauthorized)
	activate := strings.Replace(schedule, `"enabled":false`, `"enabled":true`, 1)
	require.Contains(t, request(t, http.MethodPut, path+"synthetic-schedule", machine, activate, http.StatusForbidden), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	requireMCPErrorCode(t, call(machine, tool, args("synthetic-schedule", activate), http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	grant := strings.Replace(completion, `"execution_grant_enabled":false`, `"execution_grant_enabled":true`, 1)
	require.Contains(t, request(t, http.MethodPut, path+"synthetic-completion", writer, grant, http.StatusForbidden), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	requireMCPErrorCode(t, call(writer, tool, args("synthetic-completion", grant), http.StatusOK), "VALIDATION_FAILED")
	exec(`DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=122 AND target_id=74`)
	request(t, http.MethodPut, path+"synthetic-completion", writer, completion, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("synthetic-completion", completion), http.StatusOK), "AUTH_FORBIDDEN")
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,122,'resource','pipelines',74)`)

	for _, entry := range []struct {
		trigger, body, token string
		invoke               triggerUpdateCall
	}{
		{"synthetic-webhook", webhook, writer, nil},
		{"synthetic-schedule", schedule, machine, legacyCall},
		{"synthetic-completion", completion, writer, call},
	} {
		var result string
		if entry.invoke == nil {
			result = request(t, http.MethodPut, path+entry.trigger, entry.token, entry.body, http.StatusOK)
		} else {
			numericForms := strings.NewReplacer(
				`"max_attempts":1`, `"max_attempts":1.0`,
				`"initial_delay_seconds":0`, `"initial_delay_seconds":0e0`,
				`"max_delay_seconds":0`, `"max_delay_seconds":0.0,"max_elapsed_seconds":6e1`,
			)
			result = mcpStructuredResult(t, entry.invoke(entry.token, tool, args(entry.trigger, numericForms.Replace(entry.body)), http.StatusOK))
		}
		require.Contains(t, result, `"enabled":false`)
		require.JSONEq(t, result, request(t, http.MethodGet, path+entry.trigger, entry.token, "", http.StatusOK))
	}
	var persisted, audited int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_triggers WHERE
 (id=121 AND name='Updated webhook' AND NOT enabled AND revision=3 AND receiver_id='synthetic_local_receiver_1234567890')
 OR (id=124 AND name='Updated schedule' AND NOT enabled AND revision=3 AND schedule_cron='0 6 * * *')
 OR (id=122 AND name='Updated completion' AND NOT enabled AND NOT (completion_config->>'execution_grant_enabled')::boolean)
 OR (id=123 AND name='Foreign webhook' AND enabled AND revision=2)`).Scan(&persisted))
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE organization_id=10 AND action='update' AND
 ((actor_type='user' AND actor_slug='member' AND event_class='security_audit' AND metadata->>'trigger_slug'='synthetic-webhook')
 OR (actor_type='api_key' AND actor_slug='worker' AND metadata->>'trigger_slug'='synthetic-schedule')
 OR (actor_type='user' AND actor_slug='member' AND metadata->>'trigger_slug'='synthetic-completion'))`).Scan(&audited))
	require.Equal(t, 4, persisted)
	require.Equal(t, 3, audited)
	checkDisabledTriggerCreates(t, db, writer, machine, native, request, call, legacyCall, path, schedule, completion, webhook)
}

func checkDisabledTriggerCreates(t *testing.T, db *pgxpool.Pool, writer, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, call, legacyCall triggerUpdateCall,
	path, schedule, completion, webhook string,
) {
	t.Helper()
	const tool = "create_pipeline_trigger"
	path = strings.TrimSuffix(path, "/")
	withSlug := func(slug, body string) string {
		return fmt.Sprintf(`{"slug":%q,%s`, slug, strings.TrimPrefix(body, "{"))
	}
	args := func(body string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa"},"body":%s}`, body)
	}
	scheduleDefinition := schedule
	webhookDefinition := webhook
	completionDefinition := completion
	schedule = withSlug("disabled-create-schedule", scheduleDefinition)
	completion = withSlug("disabled-create-completion", completion)
	webhook = withSlug("disabled-create-webhook", webhook)
	request(t, http.MethodPost, path, writer, schedule, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args(schedule), http.StatusOK), "AUTH_FORBIDDEN")
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=3983;
DELETE FROM roles WHERE id=3983;
DELETE FROM credentials c USING pipeline_webhook_secret_versions k, pipeline_triggers tr
WHERE c.id=k.credential_id AND tr.id=k.pipeline_trigger_id AND tr.project_environment_id=71 AND tr.slug LIKE 'disabled-create-webhook%';
DELETE FROM pipeline_triggers WHERE project_environment_id=71 AND slug LIKE 'disabled-create-%';`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES(3983,10,'Selected environment trigger creator','environment-trigger-creator');
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3983,id FROM permissions WHERE (resource,action)=('pipeline_triggers','create');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3983,'resource','project_environments',71),(10,NULL,15,3983,'resource','project_environments',71);`)
	request(t, http.MethodPost, strings.Replace(path, "catalog-qa", "catalog-staging", 1), writer, schedule, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, strings.Replace(args(schedule), "catalog-qa", "catalog-staging", 1), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, path, writer, completion, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args(completion), http.StatusOK), "AUTH_FORBIDDEN")
	active := strings.Replace(schedule, `"enabled":false`, `"enabled":true`, 1)
	require.Contains(t, request(t, http.MethodPost, path, writer, active, http.StatusForbidden), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	requireMCPErrorCode(t, call(writer, tool, args(active), http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	enabledWebhook := strings.Replace(webhook, `"enabled":false`, `"enabled":true`, 1)
	require.Contains(t, request(t, http.MethodPost, path, writer, enabledWebhook, http.StatusForbidden), "DELEGATED_WEBHOOK_ISSUANCE_UNAVAILABLE")
	requireMCPErrorCode(t, call(writer, tool, args(enabledWebhook), http.StatusOK), "VALIDATION_FAILED")
	requireMCPErrorCode(t, legacyCall(machine, tool, args(enabledWebhook), http.StatusOK), "VALIDATION_FAILED")
	requireMCPErrorCode(t, call(writer, tool, args(strings.Replace(webhook, `,"webhook":{"input_mappings":[]}`, "", 1)), http.StatusOK), "VALIDATION_FAILED")
	exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 3983,id FROM permissions WHERE (resource,action)=('pipeline_triggers','update')`)
	grant := strings.Replace(completion, `"execution_grant_enabled":false`, `"execution_grant_enabled":true`, 1)
	require.Contains(t, request(t, http.MethodPost, path, machine, grant, http.StatusForbidden), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	requireMCPErrorCode(t, call(machine, tool, args(grant), http.StatusOK), "VALIDATION_FAILED")
	for _, entry := range []struct {
		body, token string
		invoke      triggerUpdateCall
	}{
		{schedule, writer, nil},
		{completion, machine, call},
		{strings.Replace(schedule, "disabled-create-schedule", "disabled-create-legacy", 1), writer, legacyCall},
		{webhook, writer, call},
		{withSlug("disabled-create-webhook-legacy", webhookDefinition), machine, legacyCall},
		{withSlug("disabled-create-webhook-rest", webhookDefinition), writer, nil},
	} {
		var result string
		if entry.invoke == nil {
			result = request(t, http.MethodPost, path, entry.token, entry.body, http.StatusCreated)
		} else {
			result = mcpStructuredResult(t, entry.invoke(entry.token, tool, args(entry.body), http.StatusOK))
		}
		require.Contains(t, result, `"enabled":false`)
		require.NotContains(t, result, `"webhook_secret"`)
		if strings.Contains(entry.body, `"type":"webhook"`) {
			require.Contains(t, result, `"secret_configured":false`)
			require.Contains(t, result, `"enabled_key_versions":[]`)
		}
	}
	request(t, http.MethodPost, path, writer, schedule, http.StatusConflict)
	requireMCPErrorCode(t, call(writer, tool, args(schedule), http.StatusOK), "CONFLICT")
	var retained, receivers, withAuthority int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*), count(pt.receiver_id), count(*) FILTER (WHERE pt.enabled
 OR coalesce((pt.completion_config->>'execution_grant_enabled')::boolean,false)
 OR EXISTS (SELECT 1 FROM pipeline_webhook_secret_versions k WHERE k.pipeline_trigger_id=pt.id)
 OR EXISTS (SELECT 1 FROM pipeline_trigger_delegations d WHERE d.pipeline_trigger_id=pt.id))
 FROM pipeline_triggers pt WHERE project_environment_id=71 AND slug LIKE 'disabled-create-%'`).Scan(&retained, &receivers, &withAuthority))
	require.Equal(t, 6, retained)
	require.Equal(t, 3, receivers)
	require.Zero(t, withAuthority)

	t.Run("activation retains the originating grant or registration", func(t *testing.T) {
		ctx := t.Context()
		var authored []byte
		var deploymentID, initialRevision, initialVersionID int64
		var initialHash string
		require.NoError(t, db.QueryRow(ctx, `SELECT v.spec_jsonb, d.id, d.revision, v.id, v.spec_hash FROM pipeline_deployments d
JOIN pipeline_versions v ON v.id=d.current_version_id
WHERE d.project_environment_id=71 AND d.pipeline_slug='catalog'`).Scan(&authored, &deploymentID, &initialRevision, &initialVersionID, &initialHash))
		compiled, template, err := contractplan.Compile(contractplan.Input{
			Source:   contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/catalog.json"},
			Authored: authored,
			Operations: []contractplan.Operation{{
				Step: "read-orders", Role: "query", DataSource: "warehouse", Slug: "fetch-orders", Revision: "fixture",
				Content: json.RawMessage(`{"data":{"statement":"{\"sql\":\"SELECT 1\"}"},"parameters":[]}`),
			}},
		})
		require.NoError(t, err)
		parsed, err := contractplan.Read(compiled, template)
		require.NoError(t, err)
		pipeline, err := parsed.RuntimePipeline()
		require.NoError(t, err)
		_, err = compiledplans.NewRepository().Create(ctx, db, "first", "visible", compiledplans.CreateParams{
			PipelineSlug: "catalog", Digest: template, AuthoredSpecHash: parsed.AuthoredSpecHash,
			FormatVersion: contractplan.FormatVersion, Materialization: compiled,
		})
		require.NoError(t, err)
		plan, digest, err := deploymentplan.Encode(deploymentplan.Plan{
			Organization: "first", Project: "visible", Environment: "catalog-qa", Pipeline: pipeline,
			TemplateDigest: template, CompiledDigest: template, CompiledPlan: compiled,
			Targets: []deploymentplan.Target{{
				Step: "read-orders", Role: "query", Reference: "warehouse", DataSource: "warehouse",
				ConfigDigest: "sha256:" + strings.Repeat("a", 64), BindingRevision: "fixture",
			}},
		})
		require.NoError(t, err)
		_, err = deploymentresolutions.NewRepository().Create(ctx, db, "first", "visible", "catalog-qa", "catalog", template, digest, plan)
		require.NoError(t, err)
		deployedHash := parsed.AuthoredSpecHash
		var authoredVersionID int64
		require.NoError(t, db.QueryRow(ctx, `INSERT INTO pipeline_versions (project_id,pipeline_slug,spec_jsonb,spec_hash)
VALUES (11,'catalog',$1,$2) RETURNING id`, authored, deployedHash).Scan(&authoredVersionID))
		deploy := func(t *testing.T, versionID int64, resolution *string) *pipelines.PipelineDeployment {
			t.Helper()
			deployed, err := pipelines.New().Deploy(t.Context(), db, "first", "visible", "catalog-qa", pipelines.DeployParams{
				PipelineSlug: "catalog", VersionID: versionID, ResolutionDigest: resolution, DeployedByActorType: "user",
			})
			require.NoError(t, err)
			return deployed
		}
		deploymentRevision := deploy(t, authoredVersionID, &digest).Revision
		t.Cleanup(func() {
			cleanup := context.WithoutCancel(ctx)
			_, err := db.Exec(cleanup, `UPDATE pipeline_deployments SET current_version_id=$2,revision=$3,
previous_version_id=NULL,current_resolution_digest=NULL,previous_resolution_digest=NULL WHERE id=$1`,
				deploymentID, initialVersionID, initialRevision)
			require.NoError(t, err)
			_, err = db.Exec(cleanup, `DELETE FROM pipeline_triggers WHERE project_environment_id=71
AND slug IN ('standing-create-user','standing-create-machine','standing-completion-rest','standing-completion-user','standing-completion-machine')`)
			require.NoError(t, err)
		})

		enableRetries := func(body string) string {
			return strings.Replace(body,
				`"retry_policy":{"enabled":false,"max_attempts":1,"backoff_strategy":"none","initial_delay_seconds":0,"max_delay_seconds":0,"retryable_failure_kinds":[]}`,
				`"retry_policy":{"enabled":true,"max_attempts":2,"backoff_strategy":"fixed","initial_delay_seconds":30,"max_delay_seconds":30,"retryable_failure_kinds":["data_source"]}`, 1)
		}
		enablePreflight := func(body string) string {
			return strings.Replace(body, `"misfire_policy":"skip"`, `"misfire_policy":"skip","preflight_lead_time":"1h"`, 1)
		}
		userBody := enablePreflight(enableRetries(strings.Replace(active, "disabled-create-schedule", "standing-create-user", 1)))
		machineBody := enablePreflight(enableRetries(strings.Replace(active, "disabled-create-schedule", "standing-create-machine", 1)))
		setup := mcpStructuredResult(t, call(writer, tool, args(userBody), http.StatusOK))
		legacy := mcpStructuredResult(t, legacyCall(machine, tool, args(machineBody), http.StatusOK))
		for _, result := range []string{setup, legacy} {
			require.Contains(t, result, `"enabled":true`)
			require.Contains(t, result, `"max_attempts":2`)
			require.Contains(t, result, `"preflight_lead_time":"1h0m0s"`)
			require.NotContains(t, result, `"webhook_secret"`)
		}
		_, err = db.Exec(ctx, `INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,15,3983,'resource','pipeline_triggers',id FROM pipeline_triggers WHERE project_environment_id=71 AND slug='standing-create-machine'`)
		require.NoError(t, err)
		updatedBody := enablePreflight(enableRetries(strings.Replace(scheduleDefinition, `"enabled":false`, `"enabled":true`, 1)))
		updatedBody = strings.Replace(updatedBody, `"mode":"latest_deployed"`, fmt.Sprintf(`"mode":"pinned","pinned_version_hash":%q`, deployedHash), 1)
		updateArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":"standing-create-machine"},"body":%s}`, updatedBody)
		updated := mcpStructuredResult(t, call(machine, "update_pipeline_trigger", updateArgs, http.StatusOK))
		require.Contains(t, updated, `"enabled":true`)
		require.Contains(t, updated, `"max_attempts":2`)
		require.Contains(t, updated, `"preflight_lead_time":"1h0m0s"`)
		var origins int
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_trigger_delegations d
JOIN pipeline_triggers tr ON tr.id=d.pipeline_trigger_id WHERE tr.project_environment_id=71 AND (
    (tr.slug='standing-create-user' AND d.operation='createPipelineTrigger' AND d.trigger_revision=tr.revision
        AND d.user_grant_id IS NOT NULL AND d.machine_client_id IS NULL)
    OR (tr.slug='standing-create-machine' AND d.user_grant_id IS NULL AND d.machine_client_id IS NOT NULL
        AND (d.operation='createPipelineTrigger' AND d.trigger_revision=tr.revision-1
            OR d.operation='updatePipelineTrigger' AND d.trigger_revision=tr.revision)))`).Scan(&origins))
		require.Equal(t, 3, origins)
		var pinnedID, pinnedRevision int64
		var pinnedDigest string
		require.NoError(t, db.QueryRow(ctx, `SELECT d.pinned_deployment_id, d.pinned_deployment_revision, d.pinned_resolution_digest
FROM pipeline_trigger_delegations d JOIN pipeline_triggers tr ON tr.id=d.pipeline_trigger_id
WHERE tr.project_environment_id=71 AND tr.slug='standing-create-machine' AND d.trigger_revision=tr.revision`).Scan(&pinnedID, &pinnedRevision, &pinnedDigest))
		require.Equal(t, deploymentID, pinnedID)
		require.Equal(t, deploymentRevision, pinnedRevision)
		require.Equal(t, digest, pinnedDigest)

		webhookBody := strings.Replace(webhookDefinition, `"enabled":false`, `"enabled":true`, 1)
		webhookArgs := func(body string) string {
			return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":"synthetic-webhook"},"body":%s}`, body)
		}
		requireMCPErrorCode(t, call(writer, "update_pipeline_trigger", webhookArgs(webhookBody), http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		exec(`
WITH credential AS (
    INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES (10,'standing-activation-key','static_secret','pipeline_webhook','active','synthetic'::bytea) RETURNING id
)
INSERT INTO pipeline_webhook_secret_versions (organization_id,project_id,pipeline_trigger_id,credential_id,key_version)
SELECT 10,11,121,id,1 FROM credential;
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,3981,'resource','pipeline_triggers',121);
`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `
DELETE FROM pipeline_webhook_secret_versions WHERE pipeline_trigger_id=121 AND key_version=1;
DELETE FROM credentials WHERE organization_id=10 AND slug='standing-activation-key';`)
			require.NoError(t, err)
		})
		exec(`UPDATE environments SET protected=true WHERE id=(SELECT environment_id FROM project_environments WHERE id=71)`)
		requireMCPErrorCode(t, call(writer, "update_pipeline_trigger", webhookArgs(webhookBody), http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		exec(`UPDATE environments SET protected=false WHERE id=(SELECT environment_id FROM project_environments WHERE id=71)`)
		enabledWebhook := mcpStructuredResult(t, call(writer, "update_pipeline_trigger", webhookArgs(webhookBody), http.StatusOK))
		pinnedWebhookBody := strings.Replace(webhookBody, `"mode":"latest_deployed"`, fmt.Sprintf(`"mode":"pinned","pinned_version_hash":%q`, deployedHash), 1)
		pinnedWebhook := mcpStructuredResult(t, legacyCall(machine, "update_pipeline_trigger", webhookArgs(pinnedWebhookBody), http.StatusOK))
		for _, result := range []string{enabledWebhook, pinnedWebhook} {
			require.Contains(t, result, `"enabled":true`)
			require.Contains(t, result, "synthetic_local_receiver_1234567890")
			require.NotContains(t, result, `"webhook_secret"`)
		}
		require.NoError(t, db.QueryRow(ctx, `
SELECT count(*) FROM pipeline_trigger_delegations d
JOIN pipeline_triggers tr ON tr.id=d.pipeline_trigger_id
WHERE tr.id=121 AND d.operation='updatePipelineTrigger' AND (
    (d.trigger_revision=tr.revision-1 AND d.user_grant_id IS NOT NULL AND d.machine_client_id IS NULL)
    OR (d.trigger_revision=tr.revision AND d.user_grant_id IS NULL AND d.machine_client_id IS NOT NULL
        AND d.pinned_deployment_id=$1 AND d.pinned_deployment_revision=$2 AND d.pinned_resolution_digest=$3))
`, deploymentID, deploymentRevision, digest).Scan(&origins))
		require.Equal(t, 2, origins)

		const newWebhook = "disabled-create-webhook"
		const newWebhookPath = `{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":"` + newWebhook + `"}`
		newWebhookArgs := `{"path":` + newWebhookPath + `,"body":` + webhookBody + `}`
		secretPath := path + "/" + newWebhook + "/webhook-secret/rotate"
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member_id,actor.api_key_id,3981,'resource','pipeline_triggers',pt.id FROM pipeline_triggers pt
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE pt.project_environment_id=71 AND pt.slug='disabled-create-webhook'`)
		requireMCPErrorCode(t, call(writer, "update_pipeline_trigger", newWebhookArgs, http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		const prepareRotation = "prepare_pipeline_webhook_secret_rotation"
		modernReview := mcpStructuredResult(t, call(writer, prepareRotation, `{"path":`+newWebhookPath+`}`, http.StatusOK))
		legacyReview := mcpStructuredResult(t, legacyCall(machine, prepareRotation, `{"path":`+newWebhookPath+`}`, http.StatusOK))
		require.JSONEq(t, modernReview, legacyReview)
		require.Contains(t, modernReview, "/pipeline-triggers/"+newWebhook+"/webhook-secret/rotate")
		request(t, http.MethodPost, secretPath, writer, "", http.StatusForbidden)
		request(t, http.MethodPost, secretPath, machine, "", http.StatusForbidden)
		issuance := request(t, http.MethodPost, secretPath, native, "", http.StatusOK)
		var secret struct {
			KeyVersion int    `json:"key_version"`
			Value      string `json:"value"`
		}
		require.NoError(t, json.Unmarshal([]byte(issuance), &secret))
		require.Equal(t, 1, secret.KeyVersion)
		require.NotEmpty(t, secret.Value)
		for _, principal := range []struct {
			token string
			call  triggerUpdateCall
		}{{writer, call}, {machine, legacyCall}} {
			activated := mcpStructuredResult(t, principal.call(principal.token, "update_pipeline_trigger", newWebhookArgs, http.StatusOK))
			require.Contains(t, activated, `"enabled":true`)
			require.Contains(t, activated, `"secret_configured":true`)
			require.NotContains(t, activated, secret.Value)
		}
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_trigger_delegations d
JOIN pipeline_triggers tr ON tr.id=d.pipeline_trigger_id
WHERE tr.project_environment_id=71 AND tr.slug=$1 AND d.operation='updatePipelineTrigger' AND (
    (d.trigger_revision=tr.revision-1 AND d.user_grant_id IS NOT NULL AND d.machine_client_id IS NULL)
    OR (d.trigger_revision=tr.revision AND d.user_grant_id IS NULL AND d.machine_client_id IS NOT NULL))`, newWebhook).Scan(&origins))
		require.Equal(t, 2, origins)

		activeCompletion := strings.Replace(completionDefinition, `"enabled":false`, `"enabled":true`, 1)
		activeCompletion = strings.Replace(activeCompletion, `"execution_grant_enabled":false`, `"execution_grant_enabled":true`, 1)
		const completionPath = "/organizations/first/projects/visible/environments/catalog-qa/pipeline-triggers/synthetic-completion"
		completionArgs := func(body string) string {
			return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":"synthetic-completion"},"body":%s}`, body)
		}
		_, err = db.Exec(ctx, `DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=3982 AND target_id=71`)
		require.NoError(t, err)
		request(t, http.MethodPut, completionPath, writer, activeCompletion, http.StatusForbidden)
		requireMCPErrorCode(t, call(writer, "update_pipeline_trigger", completionArgs(activeCompletion), http.StatusOK), "AUTH_FORBIDDEN")
		_, err = db.Exec(ctx, `INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3982,'resource','pipelines',71),(10,NULL,15,3981,'resource','pipeline_triggers',122)`)
		require.NoError(t, err)
		const replaceDeployedSpec = `UPDATE pipeline_versions SET spec_jsonb=$1::jsonb
WHERE id=(SELECT current_version_id FROM pipeline_deployments WHERE id=$2)`
		requiresArtifact := strings.Replace(string(authored), `"query": {`, `"query": {"artifact_input":true,`, 1)
		require.NotEqual(t, string(authored), requiresArtifact)
		_, err = db.Exec(ctx, replaceDeployedSpec, requiresArtifact, deploymentID)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), replaceDeployedSpec, authored, deploymentID)
			require.NoError(t, err)
		})
		failure := request(t, http.MethodPut, completionPath, writer, activeCompletion, http.StatusForbidden)
		require.Contains(t, failure, "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		requireMCPErrorCode(t, legacyCall(machine, "update_pipeline_trigger", completionArgs(activeCompletion), http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		requireMCPErrorCode(t, legacyCall(machine, tool, args(withSlug("standing-completion-machine", activeCompletion)), http.StatusOK), "DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		var stillDisabled bool
		require.NoError(t, db.QueryRow(ctx, "SELECT NOT enabled FROM pipeline_triggers WHERE id=122").Scan(&stillDisabled))
		require.True(t, stillDisabled)
		_, err = db.Exec(ctx, replaceDeployedSpec, authored, deploymentID)
		require.NoError(t, err)

		for _, principal := range []struct {
			token string
			call  triggerUpdateCall
		}{{writer, call}, {machine, legacyCall}} {
			result := mcpStructuredResult(t, principal.call(principal.token, "update_pipeline_trigger", completionArgs(activeCompletion), http.StatusOK))
			require.Contains(t, result, `"execution_grant_enabled":true`)
			require.JSONEq(t, result, request(t, http.MethodGet, completionPath, principal.token, "", http.StatusOK))
			var exactOrigin bool
			require.NoError(t, db.QueryRow(ctx, `SELECT EXISTS (
SELECT 1 FROM pipeline_trigger_delegations d
JOIN pipeline_triggers tr ON (tr.id,tr.revision)=(d.pipeline_trigger_id,d.trigger_revision)
JOIN mcp_oauth_grants g ON (g.issuer,g.audience)=(d.issuer,d.audience)
  AND (g.grant_id=d.user_grant_id OR g.machine_client_id=d.machine_client_id)
JOIN mcp_oauth_credentials c ON c.grant_id=g.grant_id
WHERE tr.id=122 AND tr.enabled AND d.operation='updatePipelineTrigger' AND c.credential_hash=$1
)`, oauthflow.HashState(principal.token)).Scan(&exactOrigin))
			require.True(t, exactOrigin)
		}

		exec(`DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=122 AND target_id=71`)
		missingDownstream := withSlug("standing-completion-user", activeCompletion)
		request(t, http.MethodPost, path, writer, missingDownstream, http.StatusForbidden)
		requireMCPErrorCode(t, call(writer, tool, args(missingDownstream), http.StatusOK), "AUTH_FORBIDDEN")
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,122,'resource','pipelines',71)`)

		for _, principal := range []struct {
			token, slug string
			call        triggerUpdateCall
		}{{writer, "standing-completion-rest", nil}, {writer, "standing-completion-user", call}, {machine, "standing-completion-machine", legacyCall}} {
			body := withSlug(principal.slug, activeCompletion)
			var result string
			if principal.call == nil {
				result = request(t, http.MethodPost, path, principal.token, body, http.StatusCreated)
			} else {
				result = mcpStructuredResult(t, principal.call(principal.token, tool, args(body), http.StatusOK))
			}
			require.Contains(t, result, `"execution_grant_enabled":true`)
			require.NotContains(t, result, `"webhook_secret"`)
			var exactOrigin bool
			require.NoError(t, db.QueryRow(ctx, `SELECT EXISTS (
SELECT 1 FROM pipeline_trigger_delegations d
JOIN pipeline_triggers tr ON (tr.id,tr.revision)=(d.pipeline_trigger_id,d.trigger_revision)
JOIN mcp_oauth_grants g ON (g.issuer,g.audience)=(d.issuer,d.audience)
  AND (g.grant_id=d.user_grant_id OR g.machine_client_id=d.machine_client_id)
JOIN mcp_oauth_credentials c ON c.grant_id=g.grant_id
WHERE tr.project_environment_id=71 AND tr.slug=$1 AND tr.enabled
  AND d.operation='createPipelineTrigger' AND c.credential_hash=$2
)`, principal.slug, oauthflow.HashState(principal.token)).Scan(&exactOrigin))
			require.True(t, exactOrigin)
		}
		t.Run("pinned schedule and keyed webhook select an older captured deployment", func(t *testing.T) {
			deploy(t, initialVersionID, nil)
			current := deploy(t, initialVersionID, nil)
			require.Greater(t, current.Revision, deploymentRevision+1)
			require.Nil(t, current.CurrentResolutionDigest)

			schedule := mcpStructuredResult(t, call(machine, "update_pipeline_trigger", updateArgs, http.StatusOK))
			require.Contains(t, schedule, deployedHash)
			webhook := mcpStructuredResult(t, legacyCall(machine, "update_pipeline_trigger", webhookArgs(pinnedWebhookBody), http.StatusOK))
			require.Contains(t, webhook, deployedHash)
			const restSlug = "standing-retained-schedule"
			body := withSlug(restSlug, updatedBody)
			uncaptured := strings.Replace(body, deployedHash, initialHash, 1)
			request(t, http.MethodPost, path, writer, uncaptured, http.StatusForbidden)
			require.Contains(t, request(t, http.MethodPost, path, writer, body, http.StatusCreated), deployedHash)

			var captured int
			require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_trigger_delegations d
JOIN pipeline_triggers tr ON (tr.id,tr.revision)=(d.pipeline_trigger_id,d.trigger_revision)
WHERE tr.project_environment_id=71 AND tr.slug IN ('standing-create-machine','synthetic-webhook',$4)
    AND (d.pinned_deployment_id,d.pinned_deployment_revision,d.pinned_resolution_digest)=($1,$2,$3)`,
				deploymentID, deploymentRevision, digest, restSlug).Scan(&captured))
			require.Equal(t, 3, captured)

			_, err := db.Exec(t.Context(), "DELETE FROM pipeline_triggers WHERE project_environment_id=71 AND slug=$1", restSlug)
			require.NoError(t, err)
			deploy(t, authoredVersionID, &digest)
		})
		t.Run("pinned completion selects its retained authored resolution", func(t *testing.T) {
			checkRetainedCompletionPin(t, db, writer, machine, path, activeCompletion,
				authored, deployedHash, digest, parsed.Operations, request, call, legacyCall)
		})
	})
}
