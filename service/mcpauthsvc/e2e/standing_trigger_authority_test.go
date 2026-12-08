package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/events"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
)

func TestStandingTriggerDelegationKeepsItsOrigin(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "standing trigger OAuth origin")
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
	exec := func(statement string) {
		t.Helper()
		_, err := tx.Exec(ctx, statement)
		require.NoError(t, err)
	}

	exec(`
INSERT INTO organizations (id, name, slug) VALUES (81200, 'Fixture tenant', 'standing-fixture'), (81201, 'Other tenant', 'other-standing');
INSERT INTO projects (id, organization_id, name, slug) VALUES (81200, 81200, 'Fixture', 'project'), (81201, 81201, 'Other', 'project');
INSERT INTO environments (id, organization_id, name, slug) VALUES (81200, 81200, 'Fixture', 'env'), (81201, 81201, 'Other', 'env');
INSERT INTO project_environments (id, organization_id, project_id, environment_id)
VALUES (81200, 81200, 81200, 81200), (81201, 81201, 81201, 81201);
INSERT INTO roles (id, organization_id, name, slug) VALUES (81200, 81200, 'Fixture', 'standing-role');
INSERT INTO users (id, slug, email, role, verified_at)
VALUES (81200, 'standing-user', 'standing-user@example.test', 'user', now());
INSERT INTO organization_members (id, organization_id, user_id, role_id) VALUES (81200, 81200, 81200, 81200);
INSERT INTO api_keys (id, organization_id, name, slug, token_hash, token_prefix, role_id)
VALUES (81200, 81200, 'Fixture', 'standing-key', 'synthetic-standing-key', 'standing', 81200);
INSERT INTO mcp_oauth_machine_clients (issuer, audience, client_id, client_secret_hash, api_key_id, api_key_token_hash, operation_scope_keys, expires_at)
VALUES ('https://issuer.example.test', 'https://resource.example.test', 'standing-machine', repeat('a',64), 81200,
    'synthetic-standing-key', ARRAY['fixture-scope'], now() + interval '1 hour');
INSERT INTO mcp_oauth_grants (issuer, audience, client_id, member_id, authentication_version, operation_scope_keys, expires_at)
SELECT 'https://issuer.example.test', 'https://resource.example.test', 'standing-user-client', 81200, authentication_version,
    ARRAY['fixture-scope'], now() + interval '1 hour' FROM users WHERE id=81200;
INSERT INTO mcp_oauth_grants (issuer, audience, client_id, machine_client_id, expires_at)
VALUES ('https://issuer.example.test', 'https://resource.example.test', 'standing-machine', 'standing-machine', now() + interval '1 minute');
INSERT INTO pipeline_specs (id, project_id, slug, spec_jsonb, source_path, source_ref, last_applied_commit)
VALUES (81200, 81200, 'pipe', '{}', 'pipeline.yml', 'main', 'fixture'), (81201, 81201, 'pipe', '{}', 'pipeline.yml', 'main', 'fixture');
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_hash) VALUES (81200,81200,'pipe','fixture-version');
INSERT INTO pipeline_deployments (project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type)
VALUES (81200,81200,'pipe',81200,'system');
INSERT INTO pipeline_compiled_plans (project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization)
VALUES (81200,'pipe','standing-plan','fixture-version',1,'{}'::bytea);
INSERT INTO pipeline_deployment_resolutions (project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization)
VALUES (81200,81200,'pipe','standing-plan','sha256:' || repeat('a',64),'{"targets":[{"data_source":"standing-source"}]}'::bytea);
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','update'),('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 81200,id FROM permissions
WHERE (resource,action) IN (('pipeline_triggers','update'),('pipelines','execute'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (81200,81200,NULL,81200,'organization','organizations',81200),
    (81200,NULL,81200,81200,'organization','organizations',81200);
INSERT INTO pipeline_triggers (id, project_id, project_environment_id, pipeline_id, pipeline_slug, slug, name, trigger_type,
    enabled, revision, version_policy, schedule_cron, schedule_timezone, schedule_misfire_policy, created_by_actor_type, updated_by_actor_type)
VALUES (81200, 81200, 81200, 81200, 'pipe', 'user-schedule', 'User schedule', 'schedule', true, 2, 'latest_deployed', '0 0 * * *', 'UTC', 'skip', 'system', 'system'),
    (81201, 81200, 81200, 81200, 'pipe', 'machine-schedule', 'Machine schedule', 'schedule', true, 2, 'latest_deployed', '0 0 * * *', 'UTC', 'skip', 'system', 'system'),
    (81202, 81201, 81201, 81201, 'pipe', 'user-schedule', 'Foreign schedule', 'schedule', true, 2, 'latest_deployed', '0 0 * * *', 'UTC', 'skip', 'system', 'system');
`)
	const (
		operation   = "updatePipelineTrigger"
		issuer      = "https://issuer.example.test"
		audience    = "https://resource.example.test"
		userHash    = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		machineHash = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	)
	userScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
	machineScope := authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation)
	require.NotEmpty(t, userScope)
	require.NotEmpty(t, machineScope)
	execArgs := func(statement string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	execArgs("UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE member_id=81200", []string{userScope})
	execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope})
	execArgs("UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE machine_client_id='standing-machine'", []string{machineScope})
	var userGrantID, machineGrantID int64
	require.NoError(t, tx.QueryRow(ctx, "SELECT grant_id FROM mcp_oauth_grants WHERE member_id=81200").Scan(&userGrantID))
	require.NoError(t, tx.QueryRow(ctx, "SELECT grant_id FROM mcp_oauth_grants WHERE machine_client_id='standing-machine'").Scan(&machineGrantID))
	execArgs(`
INSERT INTO mcp_oauth_credentials (credential_hash,grant_id,kind,redirect_uri,challenge,expires_at)
VALUES ($1,$2,'access','','',now()+interval '1 minute'), ($3,$4,'access','','',now()+interval '1 minute')`, userHash, userGrantID, machineHash, machineGrantID)

	userTarget := authorization.StandingTriggerTarget{
		Org: "standing-fixture", Project: "project", Environment: "env", Trigger: "user-schedule", Revision: 2, Pipeline: "pipe",
	}
	machineTarget := userTarget
	machineTarget.Trigger = "machine-schedule"
	userPrincipal := authorization.DelegatedPrincipal{Organization: userTarget.Org, User: "standing-user", PrincipalID: "member:81200"}
	machinePrincipal := authorization.DelegatedPrincipal{Organization: userTarget.Org, APIKey: "standing-key", PrincipalID: "api_key:81200"}
	requestContext := func(ctx context.Context, principal authorization.DelegatedPrincipal, scope string, grantID int64, hash string) context.Context {
		verified := authorization.WithDelegatedPrincipal(ctx, principal, []string{scope}, func(context.Context, postgres.DBTX) error { return nil })
		return authorization.WithDelegatedCredential(verified, grantID, issuer, audience, hash)
	}
	require.NoError(t, authorization.SaveStandingTriggerDelegation(requestContext(ctx, userPrincipal, userScope, userGrantID, userHash), tx, userTarget, operation))
	require.NoError(t, authorization.SaveStandingTriggerDelegation(requestContext(ctx, machinePrincipal, machineScope, machineGrantID, machineHash), tx, machineTarget, operation))
	for target, wanted := range map[authorization.StandingTriggerTarget]authorization.DelegatedPrincipal{
		userTarget: userPrincipal, machineTarget: machinePrincipal,
	} {
		principal, err := authorization.CheckStandingTriggerDelegation(ctx, tx, target)
		require.NoError(t, err)
		require.Equal(t, wanted, principal)
	}

	exec(`
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload)
VALUES (81200,81200,'standing-http-key','static_secret','http','active','synthetic'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (81200,81200,81200,'standing-source','Standing source','http','{}',true);
`)

	require.NoError(t, tx.Commit(ctx))
	t.Run("webhook intake fences the exact key and OAuth origin", func(t *testing.T) {
		checkStandingWebhookIntakeLocks(t, pool, userGrantID)
	})
	tx, err = pool.Begin(ctx)
	require.NoError(t, err)

	t.Run("webhook connector authorization uses only the exact live origin", func(t *testing.T) {
		for _, fixture := range []struct {
			id                  int64
			suffix, scope, hash string
			grantID             int64
			principal           authorization.DelegatedPrincipal
		}{
			{81204, "user", userScope, userHash, userGrantID, userPrincipal},
			{81205, "machine", machineScope, machineHash, machineGrantID, machinePrincipal},
		} {
			t.Run(fixture.suffix, func(t *testing.T) {
				ctx := t.Context()
				tx, err := tx.Begin(ctx)
				require.NoError(t, err)
				defer func() { require.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) }()
				exec := func(statement string, args ...any) {
					t.Helper()
					_, err := tx.Exec(ctx, statement, args...)
					require.NoError(t, err)
				}
				target := userTarget
				target.Trigger = slug.Slug("provider-hook-" + fixture.suffix)
				receiver, root := "provider-receiver-"+fixture.suffix, "provider-root-"+fixture.suffix
				exec(`
INSERT INTO pipeline_triggers (id, project_id, project_environment_id, pipeline_id, pipeline_slug, slug, name, trigger_type,
    enabled, revision, version_policy, receiver_id, webhook_verification_strategy, webhook_input_mappings, created_by_actor_type, updated_by_actor_type)
VALUES ($1,81200,81200,81200,'pipe',$2,'Fixture provider webhook','webhook',true,2,'latest_deployed',$3,'hmac_sha256','[]','system','system');
`, fixture.id, target.Trigger, receiver)
				require.NoError(t, authorization.SaveStandingTriggerDelegation(
					requestContext(ctx, fixture.principal, fixture.scope, fixture.grantID, fixture.hash), tx, target, operation))
				var job, run, delivery int64
				require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO pipeline_webhook_deliveries (organization_id,project_id,project_environment_id,pipeline_trigger_id,receiver_id,
    delivery_id,payload_digest,payload_size_bytes,key_version,trigger_revision,pipeline_slug,version_policy,run_slug,status,
    encrypted_envelope,envelope_expires_at,received_at)
VALUES (81200,81200,81200,$1,$2,'provider-delivery',repeat('a',64),1,1,2,'pipe','latest_deployed',$3,'running',
    'synthetic'::bytea,now()+interval '1 hour',now()) RETURNING id
`, fixture.id, receiver, root).Scan(&delivery))
				require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind,queue,args,state,attempt,max_attempts,attempted_at)
VALUES ('pipeline_webhook_delivery','pipeline_webhook_standing',
    jsonb_build_object('receiver_id',$1::text,'delivery_id','provider-delivery','run_attempt',1,'standing',true),
    'running',1,1,now()) RETURNING id
`, receiver).Scan(&job))
				actor := fixture.principal.EventActor()
				require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
    pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,
    source_actor_type,source_actor_slug,source_webhook_delivery_id,worker_job_id,deployment_id,deployment_revision,deployment_resolution_digest)
SELECT 81200,81200,81200,'fixture-version','v1','pipe',$1,'env','running',0,'','{}','webhook',$1,$2,$3,$4,$5,id,revision,
    'sha256:' || repeat('a',64)
FROM pipeline_deployments WHERE project_environment_id=81200 AND pipeline_slug='pipe' RETURNING id
`, root, actor.Type.String(), actor.Slug, delivery, job).Scan(&run))

				deliveryTarget := authorization.StandingWebhookTarget{
					StandingTriggerTarget: target, ReceiverID: receiver, DeliveryID: "provider-delivery",
					DeliveryRecordID: delivery, Run: slug.Slug(root), Attempt: 1,
				}
				principal, err := authorization.CheckStandingWebhookRun(ctx, tx, deliveryTarget, job)
				require.NoError(t, err)
				require.Equal(t, fixture.principal, principal)
				_, err = authorization.CheckStandingWebhookRun(ctx, tx, deliveryTarget, job+100000)
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				otherDelivery := deliveryTarget
				otherDelivery.DeliveryRecordID++
				_, err = authorization.CheckStandingWebhookRun(ctx, tx, otherDelivery, job)
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)

				publication := authorization.WithStandingWebhookPublication(ctx, deliveryTarget, job, actor)
				require.True(t, authorization.HasQueuedPublication(publication))
				ownedJob, replay, standing := authorization.QueuedConnectorJob(publication)
				require.Equal(t, job, ownedJob)
				require.False(t, replay)
				require.True(t, standing)
				latest, err := authorization.FindStandingWebhookDeployment(publication, tx, "fixture-version")
				require.NoError(t, err)
				require.Zero(t, latest.ID)

				exec("SAVEPOINT standing_webhook_pin")
				exec("DELETE FROM pipeline_trigger_delegations WHERE pipeline_trigger_id=$1", fixture.id)
				exec("UPDATE pipeline_triggers SET version_policy='pinned', pinned_pipeline_version_id=81200 WHERE id=$1", fixture.id)
				exec("UPDATE pipeline_webhook_deliveries SET version_policy='pinned', pinned_version_hash='fixture-version' WHERE id=$1", delivery)
				exec("UPDATE pipeline_deployments SET current_resolution_digest='sha256:' || repeat('a',64) WHERE project_environment_id=81200 AND pipeline_slug='pipe'")
				require.NoError(t, authorization.SaveStandingTriggerDelegation(
					requestContext(ctx, fixture.principal, fixture.scope, fixture.grantID, fixture.hash), tx, target, operation))
				pinned, err := authorization.FindStandingWebhookDeployment(publication, tx, "fixture-version")
				require.NoError(t, err)
				require.Positive(t, pinned.ID)
				require.Positive(t, pinned.Revision)
				require.Equal(t, "sha256:"+strings.Repeat("a", 64), pinned.ResolutionDigest)
				_, err = authorization.FindStandingWebhookDeployment(publication, tx, "different-version")
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				exec("ROLLBACK TO SAVEPOINT standing_webhook_pin")
				exec("RELEASE SAVEPOINT standing_webhook_pin")

				published := 0
				publish := func(context.Context, postgres.DBTX) error {
					published++
					return nil
				}
				txm := testutil.FakeTransactionManager{Tx: tx}
				require.NoError(t, authorization.RunQueuedPublication(publication, txm, publish))
				wrongActor := authorization.WithStandingWebhookPublication(ctx, deliveryTarget, job, model.UserEventActor("different-user"))
				require.ErrorIs(t, authorization.RunQueuedPublication(wrongActor, txm, publish), authorization.ErrQueuedDelegationDenied)
				exec("UPDATE environments SET protected=true WHERE id=81200")
				require.ErrorIs(t, authorization.RunQueuedPublication(publication, txm, publish), authorization.ErrQueuedAuthorityLost)
				exec("UPDATE environments SET protected=false WHERE id=81200")
				require.Equal(t, 1, published)

				var principalID, scopeKey string
				require.NoError(t, tx.QueryRow(ctx, `
SELECT principal_id, operation_scope_key FROM pipeline_connector_origins_for_run($1,$2)
WHERE related_kind='standing_update' AND (related_locator,related_slug,related_permission)=
    ('pipeline_triggers',$3,'pipeline_triggers:update')
`, job, run, target.Trigger).Scan(&principalID, &scopeKey))
				require.Equal(t, fixture.principal.PrincipalID, principalID)
				require.Equal(t, fixture.scope, scopeKey)

				requestID, requestClaim := uuid.New(), uuid.New()
				exec(`
INSERT INTO execution_requests (id,claim_token,organization_id,data_source_id,kind,request_ciphertext,deadline_at,expires_at)
VALUES ($1,$2,81200,81200,'delegated_pipeline_connector','synthetic',now()+interval '10 minutes',now()+interval '1 hour')
`, requestID.String(), requestClaim.String())
				digest := sha256.Sum256([]byte("{}"))
				connector := executionrequests.PipelineConnectorTarget{
					JobID: job, Source: "standing-source", Credential: "standing-http-key", Type: model.DataSourceTypeHTTP,
					ConfigDigest: hex.EncodeToString(digest[:]), ConnectionRevision: 1,
				}
				require.NoError(t, tx.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE id=81200").Scan(&connector.CredentialRevision))
				requests := executionrequests.Repository{}
				bound, err := requests.BindDelegatedPipelineConnector(ctx, tx, requestID, connector)
				require.NoError(t, err)
				require.False(t, bound, "token-bound callers cannot bind a standing delivery")
				connector.StandingSchedule = true // The broker's standing flag selects durable trigger grants.
				bound, err = requests.BindDelegatedPipelineConnector(ctx, tx, requestID, connector)
				require.NoError(t, err)
				require.True(t, bound)
				exec("UPDATE execution_requests SET state='running', lease_expires_at=now()+interval '1 minute' WHERE id=$1", requestID.String())
				readProviderClaim := func() executionrequests.PipelineConnectorAuthorization {
					t.Helper()
					facts, err := requests.ClaimedPipelineConnectorAuthorization(ctx, tx, requestID, requestClaim, connector, "standing", "standing")
					require.NoError(t, err)
					return facts
				}
				claimed := readProviderClaim()
				require.Equal(t, fixture.principal.PrincipalID, claimed.Pipeline.PrincipalID)
				require.Equal(t, fixture.scope, claimed.StandingScope)
				require.Equal(t, principalID, claimed.StandingUpdate.PrincipalID)
				allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourcePipelines, claimed.Pipeline)
				require.NoError(t, err)
				require.True(t, allowed)

				exec(`
DELETE FROM role_permissions rp USING permissions p
WHERE rp.permission_id=p.id AND rp.role_id=81200 AND (p.resource,p.action)=('pipelines','execute');
`)
				allowed, err = authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourcePipelines, readProviderClaim().Pipeline)
				require.NoError(t, err)
				require.False(t, allowed)
				require.ErrorIs(t, authorization.RunQueuedPublication(publication, txm, publish), authorization.ErrQueuedAuthorityLost)
				exec(`
INSERT INTO role_permissions (role_id,permission_id) SELECT 81200,id FROM permissions WHERE (resource,action)=('pipelines','execute');
`)

				deny := func(jobID, runID int64) {
					t.Helper()
					var found bool
					require.NoError(t, tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pipeline_connector_origins_for_run($1,$2))", jobID, runID).Scan(&found))
					require.False(t, found)
				}
				deny(job+100000, run)
				deny(job, run+100000)

				exec("SAVEPOINT standing_webhook_retry")
				exec("UPDATE pipeline_runs SET status='failed', ended_at=now() WHERE id=$1", run)
				exec("UPDATE pipeline_webhook_deliveries SET attempt_number=2,pipeline_version_spec_hash='fixture-version' WHERE id=$1", delivery)
				var retryJob, retryRun int64
				require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind,queue,args,state,attempt,max_attempts,attempted_at)
SELECT kind,queue,jsonb_set(args,'{run_attempt}','2'),'running',1,1,now() FROM river_job WHERE id=$1
RETURNING id
`, job).Scan(&retryJob))
				require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
    pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,
    source_attempt_number,source_retry_of_run_slug,source_actor_type,source_actor_slug,source_webhook_delivery_id,worker_job_id,
    deployment_id,deployment_revision,deployment_resolution_digest)
SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
    pipeline_slug,run_slug || '-retry-2',source_environment_slug,'running',0,'','{}',source_type,source_root_run_slug,
    2,run_slug,source_actor_type,source_actor_slug,source_webhook_delivery_id,$2,
    deployment_id,deployment_revision,deployment_resolution_digest
FROM pipeline_runs WHERE id=$1 RETURNING id
`, run, retryJob).Scan(&retryRun))
				var retryPrincipal string
				exec("UPDATE pipeline_webhook_deliveries SET retry_max_attempts=2 WHERE id=$1", delivery)
				deny(retryJob, retryRun)
				exec("UPDATE pipeline_webhook_deliveries SET retry_enabled=true, retry_max_attempts=1 WHERE id=$1", delivery)
				deny(retryJob, retryRun)
				exec(`
UPDATE pipeline_webhook_deliveries SET retry_max_attempts=2, retry_max_elapsed_seconds=60,
    received_at=now()-interval '2 minutes' WHERE id=$1
`, delivery)
				deny(retryJob, retryRun)
				exec("UPDATE pipeline_webhook_deliveries SET received_at=now() WHERE id=$1", delivery)
				require.NoError(t, tx.QueryRow(ctx, "SELECT principal_id FROM pipeline_connector_origins_for_run($1,$2)", retryJob, retryRun).Scan(&retryPrincipal))
				require.Equal(t, principalID, retryPrincipal)
				retryTarget := deliveryTarget
				retryTarget.Attempt, retryTarget.Run = 2, slug.Slug(root+"-retry-2")
				retryPublication := authorization.WithStandingWebhookPublication(ctx, retryTarget, retryJob, actor)
				selected, err := authorization.FindStandingWebhookDeployment(retryPublication, tx, "fixture-version")
				require.NoError(t, err)
				require.Equal(t, pinned, selected)
				exec(`UPDATE pipeline_runs SET timeline='{"failure":{"outcome_uncertain":true}}' WHERE id=$1`, run)
				deny(retryJob, retryRun)
				_, err = authorization.FindStandingWebhookDeployment(retryPublication, tx, "fixture-version")
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				exec("ROLLBACK TO SAVEPOINT standing_webhook_retry")
				exec("RELEASE SAVEPOINT standing_webhook_retry")

				exec("UPDATE river_job SET queue='pipeline_webhook_replay_delegated_v2' WHERE id=$1", job)
				deny(job, run)
				exec("UPDATE river_job SET queue='pipeline_webhook_standing', args=jsonb_set(args,'{run_attempt}','2') WHERE id=$1", job)
				deny(job, run)
				exec("UPDATE river_job SET args=jsonb_set(args,'{run_attempt}','1') WHERE id=$1", job)
				if fixture.suffix == "user" {
					exec("UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1", userGrantID)
					deny(job, run)
					require.False(t, readProviderClaim().Pipeline.Valid)
					require.ErrorIs(t, authorization.RunQueuedPublication(publication, txm, publish), authorization.ErrQueuedAuthorityLost)
					exec("UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE grant_id=$1", userGrantID)
				} else {
					exec("UPDATE mcp_oauth_machine_clients SET expires_at=now()-interval '1 minute' WHERE client_id='standing-machine'")
					deny(job, run)
					require.False(t, readProviderClaim().Pipeline.Valid)
					require.ErrorIs(t, authorization.RunQueuedPublication(publication, txm, publish), authorization.ErrQueuedAuthorityLost)
					exec("UPDATE mcp_oauth_machine_clients SET expires_at=now()+interval '1 hour' WHERE client_id='standing-machine'")
				}
				checkSignedStandingWebhookIntake(t, tx, deliveryTarget, actor)
				checkStandingWebhookDispatch(t, tx, deliveryTarget, job, run, actor)
				checkStandingWebhookWorkerLoss(t, pool, tx, deliveryTarget, job, run, actor)
				exec("UPDATE pipeline_triggers SET revision=3 WHERE id=$1", fixture.id)
				deny(job, run)
			})
		}
	})

	t.Run("webhook delivery keeps exact revision ownership after replacement", func(t *testing.T) {
		ctx := t.Context()
		exec(`
INSERT INTO pipeline_triggers (id, project_id, project_environment_id, pipeline_id, pipeline_slug, slug, name, trigger_type,
    enabled, revision, version_policy, receiver_id, webhook_verification_strategy, webhook_input_mappings, created_by_actor_type, updated_by_actor_type)
VALUES (81203, 81200, 81200, 81200, 'pipe', 'fixture-webhook', 'Fixture webhook', 'webhook', true, 2, 'latest_deployed',
    'fixture-webhook-receiver', 'hmac_sha256', '[]', 'system', 'system');
`)
		webhook := userTarget
		webhook.Trigger = "fixture-webhook"
		require.NoError(t, authorization.SaveStandingTriggerDelegation(
			requestContext(ctx, userPrincipal, userScope, userGrantID, userHash), tx, webhook, operation))

		repo := pipelinewebhooks.New()
		const receiverID = "fixture-webhook-receiver"
		current, err := repo.ResolveReceiver(ctx, tx, receiverID)
		require.NoError(t, err)
		require.True(t, current.StandingDelegated)
		require.EqualValues(t, 2, current.TriggerRevision)

		exec(`
UPDATE pipeline_triggers SET revision=3 WHERE id=81203;
INSERT INTO pipeline_webhook_deliveries (organization_id,project_id,project_environment_id,pipeline_trigger_id,receiver_id,
    delivery_id,payload_digest,payload_size_bytes,key_version,trigger_revision,pipeline_slug,version_policy,run_slug,status,
    encrypted_envelope,envelope_expires_at,received_at)
VALUES
    (81200,81200,81200,81203,'fixture-webhook-receiver','standing-delivery',repeat('a',64),1,1,2,'pipe','latest_deployed',
        'standing-run','failed','synthetic'::bytea,now()+interval '1 hour',now()),
    (81200,81200,81200,81203,'fixture-webhook-receiver','native-delivery',repeat('b',64),1,1,3,'pipe','latest_deployed',
        'native-run','failed','synthetic'::bytea,now()+interval '1 hour',now());
`)
		current, err = repo.ResolveReceiver(ctx, tx, receiverID)
		require.NoError(t, err)
		require.False(t, current.StandingDelegated)
		require.EqualValues(t, 3, current.TriggerRevision)
		now := time.Now().UTC()
		standingDuplicate, err := repo.RecordDuplicate(ctx, tx, receiverID, "standing-delivery", strings.Repeat("a", 64), now, 0)
		require.NoError(t, err)
		require.True(t, standingDuplicate.Found)
		require.True(t, standingDuplicate.StandingDelegated)
		require.False(t, standingDuplicate.Duplicate)
		nativeDuplicate, err := repo.RecordDuplicate(ctx, tx, receiverID, "native-delivery", strings.Repeat("b", 64), now, 0)
		require.NoError(t, err)
		require.True(t, nativeDuplicate.Found)
		require.False(t, nativeDuplicate.StandingDelegated)
		require.True(t, nativeDuplicate.Duplicate)
		expected := map[string]bool{"standing-delivery": true, "native-delivery": false}
		for id, standing := range expected {
			delivery, err := repo.Load(ctx, tx, receiverID, id, 1, now)
			require.NoError(t, err)
			require.Equal(t, standing, delivery.StandingDelegated, id)
			diagnostic, err := repo.GetForTrigger(ctx, tx, webhook.Org, webhook.Project, webhook.Environment, webhook.Trigger, id)
			require.NoError(t, err)
			require.Equal(t, standing, diagnostic.StandingDelegated, id)
		}
		history, err := repo.ListForTrigger(ctx, tx, webhook.Org, webhook.Project, webhook.Environment, webhook.Trigger, true, model.ListRequest{Limit: 10})
		require.NoError(t, err)
		require.Len(t, history, len(expected))
		for _, row := range history {
			require.Contains(t, expected, row.DeliveryID)
			require.Equal(t, expected[row.DeliveryID], row.StandingDelegated)
		}

		_, err = repo.Replay(ctx, tx, webhook.Org, webhook.Project, webhook.Environment, webhook.Trigger, "standing-delivery", now)
		require.ErrorIs(t, err, pipelinewebhooks.ErrDeliveryNotFound)
		replay, err := repo.Replay(ctx, tx, webhook.Org, webhook.Project, webhook.Environment, webhook.Trigger, "native-delivery", now)
		require.NoError(t, err)
		require.Equal(t, 2, replay.AttemptNumber)

		exec(`
UPDATE pipeline_webhook_deliveries SET status='running' WHERE receiver_id='fixture-webhook-receiver';
INSERT INTO pipeline_run_terminal_obligations (organization_id,project_environment_id,root_run_slug,attempt_run_slug,
    attempt_status,source_type,outcome_uncertain,excluded)
VALUES (81200,81200,'standing-run','standing-run','failed','webhook',false,false),
       (81200,81200,'native-run','native-run-retry-2','failed','webhook',false,false);
`)
		pending, err := dbgen.New(tx).ListPendingRunFinalizationsForSystem(ctx)
		require.NoError(t, err)
		require.Len(t, pending, 1)
		require.Equal(t, "native-delivery", pending[0].DeliveryID)
	})

	queries := dbgen.New(tx)
	lookup := dbgen.FindStandingTriggerDelegationParams{
		OrgSlug: userTarget.Org, ProjectSlug: userTarget.Project, EnvironmentSlug: userTarget.Environment,
		TriggerSlug: userTarget.Trigger, TriggerRevision: userTarget.Revision, PipelineSlug: userTarget.Pipeline.String(),
	}

	user, err := queries.FindStandingTriggerDelegation(ctx, lookup)
	require.NoError(t, err)
	require.True(t, user.CurrentRevision.Bool)
	require.Equal(t, "standing-user", user.UserSlug)
	require.Empty(t, user.ApiKeySlug)
	require.Equal(t, []string{userScope}, user.OperationScopeKeys)
	machineLookup := lookup
	machineLookup.TriggerSlug = "machine-schedule"
	machine, err := queries.FindStandingTriggerDelegation(ctx, machineLookup)
	require.NoError(t, err)
	require.True(t, machine.CurrentRevision.Bool)
	require.Equal(t, "standing-key", machine.ApiKeySlug)
	require.Empty(t, machine.UserSlug)

	other := lookup
	other.OrgSlug = "other-standing"
	_, err = queries.FindStandingTriggerDelegation(ctx, other)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	wrongPipeline := lookup
	wrongPipeline.PipelineSlug = "other-pipe"
	user, err = queries.FindStandingTriggerDelegation(ctx, wrongPipeline)
	require.NoError(t, err)
	require.False(t, user.CurrentRevision.Bool)

	repo := pipelinetriggers.NewRepository()
	due, err := repo.ListDueScheduleTriggersForSystem(ctx, tx)
	require.NoError(t, err)
	require.Contains(t, standingDueTriggerSlugs(due), machineTarget.Trigger)

	now := time.Now().UTC().Truncate(time.Microsecond)
	fireRef := pipelinetriggers.ScheduleFireExecutionRef{
		OrgSlug: machineTarget.Org, ProjectSlug: machineTarget.Project, EnvironmentSlug: machineTarget.Environment,
		TriggerSlug: machineTarget.Trigger, TriggerRevision: machineTarget.Revision, ScheduledFireAt: now,
	}
	fireClaim, err := repo.ClaimScheduleFire(ctx, tx, pipelinetriggers.ScheduleFireClaim{
		OrgSlug: fireRef.OrgSlug, ProjectSlug: fireRef.ProjectSlug, EnvironmentSlug: fireRef.EnvironmentSlug,
		TriggerSlug: fireRef.TriggerSlug, TriggerRevision: fireRef.TriggerRevision,
		ScheduledFireAt: now, ActualFireAt: now, MisfireResult: model.PipelineTriggerScheduleMisfireResultOnTime,
	})
	require.NoError(t, err)
	require.True(t, fireClaim.Claimed)

	var jobID int64
	require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind, queue, args, state, attempt, max_attempts, attempted_at)
VALUES ('pipeline_schedule_fire_execution', 'pipeline_schedule', jsonb_build_object(
    'organization_slug', 'standing-fixture', 'project_slug', 'project', 'environment_slug', 'env',
    'trigger_slug', 'machine-schedule', 'trigger_revision', 2, 'scheduled_fire_at', $1::text),
    'running', 1, 1, now())
RETURNING id`, now.Format(time.RFC3339Nano)).Scan(&jobID))
	execArgs(`
INSERT INTO pipeline_runs (project_id, project_environment_id, pipeline_version_id, pipeline_version_spec_hash,
    api_version, pipeline_slug, run_slug, source_environment_slug, status, duration_ms, step_slug, timeline,
    source_type, source_root_run_slug, source_schedule_trigger_slug, source_schedule_trigger_revision,
    source_schedule_scheduled_fire_at, source_schedule_actual_fire_at, worker_job_id, deployment_id, deployment_revision, deployment_resolution_digest)
VALUES (81200, 81200, 81200, 'fixture-version', 'v1', 'pipe', $1, 'env', 'queued', 0, '', '{}',
    'schedule', $1, 'machine-schedule', 2, $2, $2, $3,
    (SELECT id FROM pipeline_deployments WHERE project_environment_id=81200 AND pipeline_slug='pipe'), 1, 'sha256:' || repeat('a',64))`,
		fireClaim.FireSlug, now, jobID)
	principal, err := authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, fireClaim.FireSlug, jobID)
	require.NoError(t, err)
	require.Equal(t, machinePrincipal, principal)
	_, err = authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, fireClaim.FireSlug, -1)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	_, err = authorization.CheckStandingScheduleRun(ctx, tx, userTarget, fireClaim.FireSlug, jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	_, err = authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, "different-occurrence", jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	execArgs("UPDATE river_job SET args = args || '{\"finalize_only\":true}'::jsonb WHERE id=$1", jobID)
	_, err = authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, fireClaim.FireSlug, jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	execArgs("UPDATE river_job SET args = (args - 'finalize_only') || '{\"scheduled_fire_at\":\"invalid\"}'::jsonb WHERE id=$1", jobID)
	_, err = authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, fireClaim.FireSlug, jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	execArgs("UPDATE river_job SET args = jsonb_set(args, '{scheduled_fire_at}', to_jsonb($2::text)) WHERE id=$1", jobID, now.Format(time.RFC3339Nano))

	retryAt := now.Add(time.Second)
	retryRoot, err := repo.ClaimScheduleFire(ctx, tx, pipelinetriggers.ScheduleFireClaim{
		OrgSlug: fireRef.OrgSlug, ProjectSlug: fireRef.ProjectSlug, EnvironmentSlug: fireRef.EnvironmentSlug,
		TriggerSlug: fireRef.TriggerSlug, TriggerRevision: fireRef.TriggerRevision,
		ScheduledFireAt: retryAt, ActualFireAt: retryAt, MisfireResult: model.PipelineTriggerScheduleMisfireResultOnTime,
	})
	require.NoError(t, err)
	require.True(t, retryRoot.Claimed)
	const captureDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	var deploymentID int64
	require.NoError(t, tx.QueryRow(ctx, `
SELECT id FROM pipeline_deployments WHERE project_environment_id=81200 AND pipeline_slug='pipe'`).Scan(&deploymentID))
	execArgs(`
INSERT INTO pipeline_runs (project_id, project_environment_id, pipeline_version_id, pipeline_version_spec_hash,
    api_version, pipeline_slug, run_slug, source_environment_slug, status, duration_ms, step_slug, timeline,
    source_type, source_root_run_slug, source_schedule_trigger_slug, source_schedule_trigger_revision,
    source_schedule_scheduled_fire_at, source_schedule_actual_fire_at, deployment_id, deployment_revision, deployment_resolution_digest)
VALUES (81200, 81200, 81200, 'fixture-version', 'v1', 'pipe', $1, 'env', 'failed', 0, '', '{}',
    'schedule', $1, 'machine-schedule', 2, $2, $2, $3, 1, $4);
`, retryRoot.FireSlug, retryAt, deploymentID, captureDigest)
	execArgs(`UPDATE pipeline_schedule_fires SET status='failed', run_slug=fire_slug
WHERE project_environment_id=81200 AND fire_slug=$1`, retryRoot.FireSlug)

	var retryJobID int64
	require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind, queue, args, state, attempt, max_attempts, attempted_at)
VALUES ('pipeline_trigger_retry_execution', 'pipeline_retry', jsonb_build_object(
    'organization_slug', 'standing-fixture', 'project_slug', 'project', 'environment_slug', 'env',
    'retry_attempt_slug', 'retry-attempt'), 'running', 1, 1, now())
RETURNING id`).Scan(&retryJobID))
	execArgs(`
INSERT INTO pipeline_trigger_retry_attempts (project_environment_id, pipeline_trigger_id, attempt_slug, status,
    trigger_revision, pipeline_slug, version_policy, pipeline_version_spec_hash, source_type,
    source_summary, source_entrypoint, source_actor_type, source_schedule_scheduled_fire_at,
    source_schedule_actual_fire_at, root_run_slug, retry_of_run_slug, run_slug, attempt_number, scheduled_at)
SELECT 81200, id, 'retry-attempt', 'queued', 2, 'pipe', 'latest_deployed', 'fixture-version', 'schedule',
    'synthetic schedule retry', 'schedule', 'system', $2, $2, $1, $1, 'retry-run', 2, $2
FROM pipeline_triggers WHERE project_environment_id = 81200 AND slug = 'machine-schedule'`, retryRoot.FireSlug, retryAt)
	execArgs(`
INSERT INTO pipeline_runs (project_id, project_environment_id, pipeline_version_id, pipeline_version_spec_hash,
    api_version, pipeline_slug, run_slug, source_environment_slug, status, duration_ms, step_slug, timeline,
    source_type, source_attempt_number, source_root_run_slug, source_retry_of_run_slug, source_schedule_trigger_slug,
    source_schedule_trigger_revision, source_schedule_scheduled_fire_at, source_schedule_actual_fire_at, worker_job_id)
VALUES (81200, 81200, NULL, NULL, 'v1', 'pipe', 'retry-run', 'env', 'queued', 0, '', '{}',
    'schedule', 2, $1, $1, 'machine-schedule', 2, $2, $2, $3)`, retryRoot.FireSlug, retryAt, retryJobID)
	checkRetry := func(job int64) (authorization.DelegatedPrincipal, authorization.StandingScheduleDeployment, error) {
		return authorization.CheckStandingScheduleRetry(ctx, tx, machineTarget, "retry-attempt", "retry-run", job)
	}
	principal, capture, err := checkRetry(retryJobID)
	require.NoError(t, err)
	require.Equal(t, machinePrincipal, principal)
	require.Equal(t, authorization.StandingScheduleDeployment{ID: deploymentID, Revision: 1, ResolutionDigest: captureDigest, VersionHash: "fixture-version"}, capture)

	// A later deployment cannot change the captured resolution of an existing retry.
	execArgs("UPDATE pipeline_deployments SET revision=2 WHERE id=$1", deploymentID)
	_, redeployed, err := checkRetry(retryJobID)
	require.NoError(t, err)
	require.Equal(t, capture, redeployed)
	execArgs("UPDATE pipeline_deployments SET revision=1 WHERE id=$1", deploymentID)

	// The correct owner can only cancel its retry if the failed occurrence link is lost.
	execArgs("UPDATE pipeline_schedule_fires SET run_slug=NULL WHERE project_environment_id=81200 AND fire_slug=$1", retryRoot.FireSlug)
	_, refusedCapture, err := checkRetry(retryJobID)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Equal(t, authorization.StandingScheduleDeployment{}, refusedCapture)
	execArgs("UPDATE pipeline_schedule_fires SET run_slug=fire_slug WHERE project_environment_id=81200 AND fire_slug=$1", retryRoot.FireSlug)

	exec("UPDATE pipeline_trigger_retry_attempts SET pipeline_version_spec_hash='different-version' WHERE attempt_slug='retry-attempt'")
	_, _, err = checkRetry(retryJobID)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	exec("UPDATE pipeline_trigger_retry_attempts SET pipeline_version_spec_hash='fixture-version' WHERE attempt_slug='retry-attempt'")
	_, _, err = checkRetry(jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	execArgs("UPDATE river_job SET args = args || '{\"finalize_only\":true}'::jsonb WHERE id=$1", retryJobID)
	_, _, err = checkRetry(retryJobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	execArgs("UPDATE river_job SET args = args - 'finalize_only' WHERE id=$1", retryJobID)
	execArgs("UPDATE pipeline_runs SET source_retry_of_run_slug = 'different-run' WHERE project_environment_id=81200 AND run_slug='retry-run'")
	_, _, err = checkRetry(retryJobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	exec("UPDATE pipeline_trigger_retry_attempts SET retry_of_run_slug='different-run' WHERE attempt_slug='retry-attempt'")
	_, _, err = checkRetry(retryJobID)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	execArgs("UPDATE pipeline_trigger_retry_attempts SET retry_of_run_slug=$1 WHERE attempt_slug='retry-attempt'", retryRoot.FireSlug)
	execArgs("UPDATE pipeline_runs SET source_retry_of_run_slug = $1 WHERE project_environment_id=81200 AND run_slug='retry-run'", retryRoot.FireSlug)

	// A machine belongs to its registration, so losing a short-lived access grant does not end the schedule.
	exec("DELETE FROM mcp_oauth_grants WHERE machine_client_id='standing-machine'")
	principal, renewed, err := checkRetry(retryJobID)
	require.NoError(t, err)
	require.Equal(t, machinePrincipal, principal)
	require.Equal(t, capture, renewed)
	machine, err = queries.FindStandingTriggerDelegation(ctx, machineLookup)
	require.NoError(t, err)
	require.Equal(t, "standing-key", machine.ApiKeySlug)
	principal, err = authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, fireClaim.FireSlug, jobID)
	require.NoError(t, err)
	require.Equal(t, machinePrincipal, principal)

	publication := authorization.WithStandingSchedulePublication(ctx, machineTarget, fireClaim.FireSlug, jobID, model.APIKeyEventActor(machinePrincipal.APIKey))
	require.True(t, authorization.HasQueuedPublication(publication))
	ownedJobID, replay, standing := authorization.QueuedConnectorJob(publication)
	require.Equal(t, jobID, ownedJobID)
	require.False(t, replay)
	require.True(t, standing)
	txManager := testutil.FakeTransactionManager{Tx: tx}
	published := false
	publish := func(context.Context, postgres.DBTX) error {
		published = true
		return nil
	}
	require.NoError(t, authorization.RunQueuedPublication(publication, txManager, publish))
	require.True(t, published)

	requestID, requestClaim := uuid.New(), uuid.New()

	t.Run("preflight schema scope stays with the origin and selected data source", func(t *testing.T) {
		const source = "standing-source"
		origins := []struct {
			target    authorization.StandingTriggerTarget
			principal authorization.DelegatedPrincipal
		}{{userTarget, userPrincipal}, {machineTarget, machinePrincipal}}
		for _, origin := range origins {
			_, err := authorization.CheckStandingPreflightSchemaAccess(ctx, tx, origin.target, source, 81200)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		}
		// The separate refresh scope must be on the retained origin, and current OPA must still allow the source.
		userRefresh := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, "refreshDataSourceSchema")
		machineRefresh := authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, "refreshDataSourceSchema")
		require.NotEmpty(t, userRefresh)
		require.NotEmpty(t, machineRefresh)
		execArgs("UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE member_id=81200", []string{userScope, userRefresh})
		execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope, machineRefresh})
		for _, origin := range origins {
			_, err := authorization.CheckStandingPreflightSchemaAccess(ctx, tx, origin.target, source, 81200)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		}
		exec(`
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 81200,id FROM permissions WHERE (resource,action)=('datasources','update');`)
		for _, origin := range origins {
			actor, err := authorization.CheckStandingPreflightSchemaAccess(ctx, tx, origin.target, source, 81200)
			require.NoError(t, err)
			require.Equal(t, origin.principal, actor)

			_, err = authorization.CheckStandingPreflightSchemaAccess(ctx, tx, origin.target, source, 81201)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		}
		var revision time.Time
		require.NoError(t, tx.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE id=81200").Scan(&revision))
		configDigest := sha256.Sum256([]byte("{}"))
		request := jobs.DataSourceSchemaImportArgs{
			Delegated: true, StandingPreflight: true, OrganizationSlug: machineTarget.Org, DataSourceSlug: source,
			AttemptID: "test-standing-attempt", RequestedAt: now, Actor: machinePrincipal.EventActor(),
			Provider: &jobs.SchemaImportProvider{
				ConnectionRevision: 1,
				ConfigDigest:       hex.EncodeToString(configDigest[:]),
				CredentialVersion:  "standing-http-key/" + revision.UTC().Format(time.RFC3339Nano),
			},
		}
		raw, err := json.Marshal(request)
		require.NoError(t, err)
		execArgs(`
UPDATE data_sources SET schema_import_status='importing', schema_import_attempt_id=$1, schema_import_started_at=$2
WHERE id=81200`, request.AttemptID, now)
		exec("UPDATE pipeline_triggers SET schedule_preflight_lead_minutes=60 WHERE id=81201")
		when := now.Add(time.Hour)
		var parentID, childID int64
		require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind, queue, args, state, attempt, max_attempts, attempted_at)
VALUES ('pipeline_schedule_preflight','pipeline_schedule',jsonb_build_object(
    'organization_slug','standing-fixture','project_slug','project','environment_slug','env',
    'trigger_slug','machine-schedule','trigger_revision',2,'scheduled_fire_at',$1::text),'running',1,3,now())
RETURNING id`, when.Format(time.RFC3339Nano)).Scan(&parentID))
		execArgs(`
INSERT INTO pipeline_schedule_preflights (pipeline_trigger_id,trigger_revision,scheduled_fire_at,preflight_at,
    pipeline_slug,worker_job_id,schema_refreshes)
VALUES (81201,2,$1,$2,'pipe',$3,jsonb_build_object('standing-source',$2::timestamptz))`, when, now, parentID)
		require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind, queue, args, state, max_attempts)
VALUES ('data_source_schema_import','data_source_schema_import_standing_v1',$1::jsonb,'available',3)
RETURNING id`, raw).Scan(&childID))
		worker := authorization.StandingPreflightWorker{Target: machineTarget, ScheduledFireAt: when, JobID: parentID}
		imposter := worker
		imposter.JobID = childID
		require.ErrorIs(t, authorization.BindStandingPreflightSchemaJob(ctx, tx, imposter, childID, source, 81200, raw), authorization.ErrQueuedDelegationDenied)
		execArgs("UPDATE river_job SET metadata=metadata || jsonb_build_object('cancel_attempted_at',now()) WHERE id=$1", parentID)
		require.ErrorIs(t, authorization.BindStandingPreflightSchemaJob(ctx, tx, worker, childID, source, 81200, raw), authorization.ErrQueuedDelegationDenied)
		execArgs("UPDATE river_job SET metadata=metadata-'cancel_attempted_at' WHERE id=$1", parentID)
		require.NoError(t, authorization.BindStandingPreflightSchemaJob(ctx, tx, worker, childID, source, 81200, raw))
		t.Run("owning scheduler only accepts the captured resolution and its own schema result", func(t *testing.T) {
			exec("SAVEPOINT standing_preflight_poll")
			defer exec("ROLLBACK TO SAVEPOINT standing_preflight_poll")
			exec(`UPDATE pipeline_triggers SET version_policy='pinned', pinned_pipeline_version_id=81200 WHERE id=81201`)
			execArgs(`UPDATE pipeline_trigger_delegations SET pinned_deployment_id=$1, pinned_deployment_revision=1,
				pinned_resolution_digest=$2 WHERE pipeline_trigger_id=81201 AND trigger_revision=2`, deploymentID, captureDigest)
			stack := datasourcee2e.NewStack(t, pool)
			stack.Txm = txManager
			resolved := 0
			pipeline := &pipelinespec.Pipeline{Steps: []pipelinespec.Step{{Query: &pipelinespec.QueryRef{DataSourceSlug: source}}}}
			preflight := fixtureStandingPreflightPipeline{
				resolve: func(version, digest *string) *pipelinesvc.ScheduledPreflightTarget {
					resolved++
					require.NotNil(t, version)
					require.NotNil(t, digest)
					require.Equal(t, "fixture-version", *version)
					require.Equal(t, captureDigest, *digest)
					return &pipelinesvc.ScheduledPreflightTarget{VersionHash: *version, ResolutionDigest: digest, Pipeline: pipeline}
				},
			}
			scheduler := pipelineschedulesvc.New(txManager, pipelinetriggers.NewRepository(), nil, nil, nil,
				pipelineschedulesvc.WithPreflightServices(preflight, stack.Service(t, nil)))
			preflightArgs := jobs.PipelineSchedulePreflightArgs{
				OrganizationSlug: machineTarget.Org, ProjectSlug: machineTarget.Project, EnvironmentSlug: machineTarget.Environment,
				TriggerSlug: machineTarget.Trigger, TriggerRevision: machineTarget.Revision, ScheduledFireAt: when,
			}
			_, err := scheduler.ExecuteSchedulePreflight(authorization.WithQueuedJobID(ctx, childID), preflightArgs)
			require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
			parent := authorization.WithQueuedJobID(ctx, parentID)
			waiting, err := scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.True(t, waiting)
			require.Zero(t, resolved)

			exec("SAVEPOINT standing_preflight_scope")
			execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope})
			waiting, err = scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.False(t, waiting)
			require.Zero(t, resolved)
			var diagnostics []model.PipelineSchedulePreflightDiagnostic
			require.NoError(t, tx.QueryRow(ctx, "SELECT diagnostics FROM pipeline_schedule_preflights WHERE worker_job_id=$1", parentID).Scan(&diagnostics))
			require.Len(t, diagnostics, 1)
			require.Equal(t, authorization.ErrQueuedAuthorityLost.Code(), diagnostics[0].Code)
			exec("ROLLBACK TO SAVEPOINT standing_preflight_scope")

			// Run a fresh refresh through the scheduler and the real import service with a synthetic provider.
			execArgs("DELETE FROM standing_preflight_schema_jobs WHERE job_id=$1", childID)
			execArgs("UPDATE pipeline_schedule_preflights SET schema_refreshes=NULL WHERE worker_job_id=$1", parentID)
			_, err = stack.SchemaRepo.ResetImportByDataSourceSlug(ctx, tx, machineTarget.Org, source)
			require.NoError(t, err)
			key := []byte("0123456789abcdef0123456789abcdef")
			keyring, err := crypto.NewCredentialKeyring("fixture", map[string][]byte{"fixture": key}, key)
			require.NoError(t, err)
			encrypted, err := keyring.Seal(crypto.CredentialScope{
				Tenant: machineTarget.Org.String(), Resource: "standing-http-key", Purpose: "static-secret", SchemaVersion: 1,
			}, []byte(`{}`))
			require.NoError(t, err)
			execArgs("UPDATE credentials SET encrypted_payload=$1 WHERE id=81200", encrypted)
			credentials, err := credentialssvc.New(txManager, repocredentials.New(), keyring, nil, clock.New(), false)
			require.NoError(t, err)
			enqueueClient, err := queue.NewEnqueueOnly(pool)
			require.NoError(t, err)
			producer, err := workerproducer.NewDataSourceSchemaImportProducer(queue.NewEnqueuer(enqueueClient))
			require.NoError(t, err)
			var guardedChild int64
			called := 0
			provider := fixtureStandingSchemaProvider(func(_ context.Context, req datasourcessvc.SchemaIntrospectionRequest) ([]byte, error) {
				called++
				require.True(t, req.StandingPreflight)
				require.Equal(t, guardedChild, req.DelegatedJobID)
				require.Equal(t, slug.Slug(source), req.DataSourceSlug)
				return []byte(`{"schema_type":"http","type":"http","payload":{"operations":[]}}`), nil
			})
			eventsProducer := eventtest.NewProducer(eventssvc.New(txManager, events.New(), clock.New()))
			dataSources, err := datasourcessvc.New(txManager, stack.Repo, stack.SchemaRepo, nil, credentials,
				datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission, nil,
				eventsProducer, producer, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: provider})
			require.NoError(t, err)
			scheduler = pipelineschedulesvc.New(txManager, pipelinetriggers.NewRepository(), nil, nil, nil,
				pipelineschedulesvc.WithPreflightServices(preflight, dataSources))

			exec("SAVEPOINT standing_preflight_admission_scope")
			execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope})
			waiting, err = scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.False(t, waiting)
			require.NoError(t, tx.QueryRow(ctx, "SELECT diagnostics FROM pipeline_schedule_preflights WHERE worker_job_id=$1 AND completed_at IS NOT NULL", parentID).Scan(&diagnostics))
			require.Len(t, diagnostics, 1)
			require.Equal(t, authorization.ErrQueuedAuthorityLost.Code(), diagnostics[0].Code)
			var childCount int
			require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM standing_preflight_schema_jobs WHERE preflight_job_id=$1", parentID).Scan(&childCount))
			require.Zero(t, childCount)
			exec("ROLLBACK TO SAVEPOINT standing_preflight_admission_scope")

			exec("SAVEPOINT standing_preflight_unavailable_provider")
			exec("UPDATE credentials SET status='revoked', revoked_at=now() WHERE id=81200")
			waiting, err = scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.False(t, waiting)
			require.NoError(t, tx.QueryRow(ctx, "SELECT diagnostics FROM pipeline_schedule_preflights WHERE worker_job_id=$1 AND completed_at IS NOT NULL", parentID).Scan(&diagnostics))
			require.Len(t, diagnostics, 1)
			require.Equal(t, "STANDING_SCHEDULE_UNAVAILABLE", diagnostics[0].Code)
			require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM standing_preflight_schema_jobs WHERE preflight_job_id=$1", parentID).Scan(&childCount))
			require.Zero(t, childCount)
			exec("ROLLBACK TO SAVEPOINT standing_preflight_unavailable_provider")

			exec("SAVEPOINT standing_preflight_unrelated_import")
			unrelated, err := stack.SchemaRepo.StartImportByDataSourceSlug(ctx, tx, machineTarget.Org, source, "another-import", now)
			require.NoError(t, err)
			require.True(t, unrelated.Started)
			waiting, err = scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.True(t, waiting)
			var remainsUnclaimed bool
			require.NoError(t, tx.QueryRow(ctx, "SELECT completed_at IS NULL AND schema_refreshes IS NULL FROM pipeline_schedule_preflights WHERE worker_job_id=$1", parentID).Scan(&remainsUnclaimed))
			require.True(t, remainsUnclaimed)
			exec("ROLLBACK TO SAVEPOINT standing_preflight_unrelated_import")
			resolved = 0

			waiting, err = scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.True(t, waiting)
			require.Equal(t, 1, resolved)
			var queued jobs.DataSourceSchemaImportArgs
			require.NoError(t, tx.QueryRow(ctx, `SELECT job.id, job.args FROM standing_preflight_schema_jobs bound
				JOIN river_job job ON job.id=bound.job_id WHERE bound.preflight_job_id=$1`, parentID).Scan(&guardedChild, &queued))
			require.Equal(t, machinePrincipal.EventActor(), queued.Actor)
			execArgs("UPDATE river_job SET state='scheduled' WHERE id=$1", parentID)
			execArgs("UPDATE river_job SET state='running', attempt=1, attempted_at=now() WHERE id=$1", guardedChild)
			child := authorization.WithQueuedJobID(ctx, guardedChild)
			result, err := dataSources.ExecuteQueuedSchemaImport(child, queued)
			require.NoError(t, err)
			require.Equal(t, model.DataSourceSchemaImportStatusReady, result.Status)
			require.Equal(t, 1, called)
			execArgs("UPDATE river_job SET state='running' WHERE id=$1", parentID)
			waiting, err = scheduler.ExecuteSchedulePreflight(parent, preflightArgs)
			require.NoError(t, err)
			require.False(t, waiting)
			require.Equal(t, 2, resolved)
			require.NoError(t, tx.QueryRow(ctx, "SELECT diagnostics FROM pipeline_schedule_preflights WHERE worker_job_id=$1 AND completed_at IS NOT NULL", parentID).Scan(&diagnostics))
			require.Empty(t, diagnostics)
		})
		imports := datasources.NewSchemaMetadataRepository()
		next, err := imports.StartImportByDataSourceSlug(ctx, tx, machineTarget.Org, source, "next-attempt", now.Add(time.Second))
		require.NoError(t, err)
		require.False(t, next.Started, "a live standing attempt still coalesces an authorized refresh")
		require.ErrorIs(t, authorization.RefuseStandingSchemaJobAsNative(ctx, tx, childID), authorization.ErrQueuedDelegationDenied)
		require.NoError(t, authorization.RefuseStandingSchemaJobAsNative(ctx, tx, parentID))
		_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)

		// The parent can yield before the independently claimed child starts.
		execArgs("UPDATE river_job SET state='scheduled' WHERE id=$1", parentID)
		execArgs("UPDATE river_job SET state='running', attempt=1, attempted_at=now() WHERE id=$1", childID)
		actor, err := authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.NoError(t, err)
		require.Equal(t, machinePrincipal, actor)
		providerRequest, providerClaim := uuid.New(), uuid.New()
		execArgs(`
INSERT INTO execution_requests (id,claim_token,organization_id,data_source_id,scope_data_source_id,kind,
    request_ciphertext,deadline_at,expires_at)
VALUES ($1,$2,81200,81200,81200,'delegated_schema_introspection','synthetic',now()+interval '10 minutes',now()+interval '1 hour')`,
			providerRequest.String(), providerClaim.String())
		executions := executionrequests.Repository{}
		target := executionrequests.SchemaTarget{
			RequestID: providerRequest, JobID: childID, SourceType: "http", Config: []byte("{}"),
			Credential: "standing-http-key", CredentialUpdatedAt: revision,
		}
		bound, err := executions.BindDelegatedSchema(ctx, tx, target)
		require.NoError(t, err)
		require.False(t, bound, "an access-token request cannot claim a standing schema import")
		target.StandingPreflight = true
		bound, err = executions.BindDelegatedSchema(ctx, tx, target)
		require.NoError(t, err)
		require.True(t, bound)
		execArgs("UPDATE execution_requests SET state='running', lease_expires_at=now()+interval '1 minute' WHERE id=$1", providerRequest.String())
		scopes := executionrequests.StandingSchemaScopes{
			UserRefresh: userRefresh, MachineRefresh: machineRefresh, UserUpdate: userScope, MachineUpdate: machineScope,
			UserReviewedPin:    authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationConfirmPipelineTriggerPin),
			MachineReviewedPin: authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, authorization.OperationConfirmPipelineTriggerPin),
		}
		providerFacts := func(claim uuid.UUID) executionrequests.StandingSchemaAuthorization {
			t.Helper()
			facts, err := executions.ClaimedStandingSchemaAuthorization(ctx, tx, providerRequest, claim, scopes)
			require.NoError(t, err)
			return facts
		}
		require.Empty(t, providerFacts(uuid.New()).Operation, "wrong executor claim has no authority facts")
		facts := providerFacts(providerClaim)
		require.Equal(t, operation, facts.Operation)
		require.Equal(t, machinePrincipal.PrincipalID, facts.DataSource.PrincipalID)
		for _, check := range []struct {
			facts    model.AuthorizationFacts
			action   model.Action
			resource model.Resource
		}{
			{facts.DataSource, model.Update, model.ResourceDataSources},
			{facts.Pipeline, model.Execute, model.ResourcePipelines},
			{facts.TriggerUpdate, model.Update, model.ResourcePipelineTriggers},
		} {
			allowed, err := authorization.CanWithResolvedFacts(ctx, check.action, check.resource, check.facts)
			require.NoError(t, err)
			require.True(t, allowed)
		}
		exec("SAVEPOINT reviewed_pin_schema_origin")
		execArgs("UPDATE pipeline_trigger_delegations SET operation_scope_key=$1 WHERE pipeline_trigger_id=81201 AND trigger_revision=2", scopes.MachineReviewedPin)
		execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{scopes.MachineReviewedPin, machineRefresh})
		facts = providerFacts(providerClaim)
		require.Equal(t, operation, facts.Operation)
		require.Equal(t, machinePrincipal.PrincipalID, facts.TriggerUpdate.PrincipalID)
		execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope, machineRefresh})
		require.Empty(t, providerFacts(providerClaim).Operation, "ordinary update consent cannot replace the reviewed pin consent")

		execArgs(`UPDATE pipeline_trigger_delegations
SET operation_scope_key=$1, user_grant_id=$2, machine_client_id=NULL, principal_id=$3
WHERE pipeline_trigger_id=81201 AND trigger_revision=2`, scopes.UserReviewedPin, userGrantID, userPrincipal.PrincipalID)
		execArgs("UPDATE standing_preflight_schema_jobs SET refresh_scope_key=$1 WHERE job_id=$2", userRefresh, childID)
		execArgs("UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE grant_id=$2", []string{scopes.UserReviewedPin, userRefresh}, userGrantID)
		facts = providerFacts(providerClaim)
		require.Equal(t, operation, facts.Operation)
		require.Equal(t, userPrincipal.PrincipalID, facts.TriggerUpdate.PrincipalID)
		execArgs("UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE grant_id=$2", []string{scopes.UserReviewedPin}, userGrantID)
		require.Empty(t, providerFacts(providerClaim).Operation, "reviewed pin consent does not replace refresh consent")
		exec("ROLLBACK TO SAVEPOINT reviewed_pin_schema_origin")

		execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope})
		require.Empty(t, providerFacts(providerClaim).Operation, "removing refresh scope stops an already claimed provider")
		exec("CREATE ROLE fixture_standing_schema_executor")
		exec("GRANT EXECUTE ON FUNCTION public.claimed_standing_schema_authorization(uuid,uuid,text,text,text,text,text,text) TO fixture_standing_schema_executor")
		exec("SET LOCAL ROLE fixture_standing_schema_executor")
		substituted := scopes
		substituted.MachineRefresh = machineScope
		selected, err := executions.ClaimedStandingSchemaAuthorization(ctx, tx, providerRequest, providerClaim, substituted)
		require.NoError(t, err)
		require.Empty(t, selected.Operation, "a different active scope cannot authorize schema refresh")
		exec("RESET ROLE")
		execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope, machineRefresh})
		execArgs("UPDATE river_job SET state='running', attempted_at=now() WHERE id=$1", parentID)
		for _, id := range []int64{parentID, childID} {
			execArgs("UPDATE river_job SET metadata=metadata || jsonb_build_object('cancel_attempted_at',now()) WHERE id=$1", id)
			_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			require.Empty(t, providerFacts(providerClaim).Operation)
			execArgs("UPDATE river_job SET metadata=metadata-'cancel_attempted_at' WHERE id=$1", id)
		}
		execArgs("UPDATE river_job SET state='cancelled', finalized_at=now() WHERE id=$1", parentID)
		_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		execArgs("UPDATE river_job SET state='scheduled', finalized_at=NULL WHERE id=$1", parentID)
		execArgs("UPDATE river_job SET args=args || jsonb_build_object('scheduled_fire_at','invalid') WHERE id=$1", parentID)
		_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		execArgs("UPDATE river_job SET args=args || jsonb_build_object('scheduled_fire_at',$2::text) WHERE id=$1", parentID, when.Format(time.RFC3339Nano))
		execArgs("UPDATE river_job SET args=args || jsonb_build_object('attempt_id','wrong-attempt') WHERE id=$1", childID)
		_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
		execArgs("UPDATE river_job SET args=$1::jsonb WHERE id=$2", raw, childID)

		exec("SAVEPOINT remove_standing_parent")
		exec("DELETE FROM pipeline_triggers WHERE id=81201")
		_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		require.ErrorIs(t, authorization.RefuseStandingSchemaJobAsNative(ctx, tx, childID), authorization.ErrQueuedDelegationDenied)
		execArgs("DELETE FROM river_job WHERE id=$1", childID)
		require.NoError(t, authorization.RefuseStandingSchemaJobAsNative(ctx, tx, childID))
		next, err = imports.StartImportByDataSourceSlug(ctx, tx, machineTarget.Org, source, "next-attempt", now.Add(time.Second))
		require.NoError(t, err)
		require.True(t, next.Started, "a retired child cannot strand the source in importing state")
		exec("ROLLBACK TO SAVEPOINT remove_standing_parent")

		exec(`
DELETE FROM role_permissions rp USING permissions p
WHERE rp.permission_id=p.id AND rp.role_id=81200 AND (p.resource,p.action)=('datasources','update');`)
		_, err = authorization.CheckStandingPreflightSchemaJob(ctx, tx, childID, raw)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		exec("UPDATE pipeline_triggers SET schedule_preflight_lead_minutes=NULL WHERE id=81201")
		execArgs("UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE member_id=81200", []string{userScope})
		execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope})
	})

	execArgs(`
INSERT INTO execution_requests (id,claim_token,organization_id,data_source_id,kind,request_ciphertext,deadline_at,expires_at)
VALUES ($1,$2,81200,81200,'delegated_pipeline_connector','synthetic',now()+interval '10 minutes',now()+interval '1 hour')`,
		requestID.String(), requestClaim.String())
	digest := sha256.Sum256([]byte("{}"))
	connector := executionrequests.PipelineConnectorTarget{
		JobID: jobID, StandingSchedule: true, Source: "standing-source", Credential: "standing-http-key",
		Type: model.DataSourceTypeHTTP, ConfigDigest: hex.EncodeToString(digest[:]), ConnectionRevision: 1,
	}
	require.NoError(t, tx.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE id=81200").Scan(&connector.CredentialRevision))
	requests := executionrequests.Repository{}
	bound, err := requests.BindDelegatedPipelineConnector(ctx, tx, requestID, connector)
	require.NoError(t, err)
	require.False(t, bound, "pre-admission run and fire cannot call providers")
	execArgs("UPDATE pipeline_runs SET status='running' WHERE project_environment_id=81200 AND run_slug=$1", fireClaim.FireSlug)
	execArgs("UPDATE pipeline_schedule_fires SET status='running' WHERE project_environment_id=81200 AND fire_slug=$1", fireClaim.FireSlug)
	nativeConnector := connector
	nativeConnector.StandingSchedule = false
	bound, err = requests.BindDelegatedPipelineConnector(ctx, tx, requestID, nativeConnector)
	require.NoError(t, err)
	require.False(t, bound, "token-bound dispatch cannot claim a standing run")
	bound, err = requests.BindDelegatedPipelineConnector(ctx, tx, requestID, connector)
	require.NoError(t, err)
	require.True(t, bound)
	execArgs("UPDATE execution_requests SET state='running', lease_expires_at=now()+interval '1 minute' WHERE id=$1", requestID.String())
	readProviderFacts := func() executionrequests.PipelineConnectorAuthorization {
		t.Helper()
		facts, err := requests.ClaimedPipelineConnectorAuthorization(ctx, tx, requestID, requestClaim, connector, "standing", "standing")
		require.NoError(t, err)
		return facts
	}
	facts := readProviderFacts()
	require.Equal(t, machineScope, facts.StandingScope)
	require.Equal(t, machinePrincipal.PrincipalID, facts.Pipeline.PrincipalID)
	require.Equal(t, "pipeline_triggers:81201", facts.StandingUpdate.TargetID)
	require.False(t, facts.StandingCreate.Valid)
	refused, err := requests.ClaimedPipelineConnectorAuthorization(ctx, tx, requestID, requestClaim, connector, userScope, machineScope)
	require.NoError(t, err)
	require.False(t, refused.Pipeline.Valid)

	retryRequest, retryClaim := uuid.New(), uuid.New()
	execArgs(`
INSERT INTO execution_requests (id,claim_token,organization_id,data_source_id,kind,request_ciphertext,deadline_at,expires_at)
VALUES ($1,$2,81200,81200,'delegated_pipeline_connector','synthetic',now()+interval '10 minutes',now()+interval '1 hour')`,
		retryRequest.String(), retryClaim.String())
	retryConnector := connector
	retryConnector.JobID = retryJobID
	bindRetryProvider := func(target executionrequests.PipelineConnectorTarget) bool {
		t.Helper()
		bound, err := requests.BindDelegatedPipelineConnector(ctx, tx, retryRequest, target)
		require.NoError(t, err)
		return bound
	}
	require.False(t, bindRetryProvider(retryConnector), "queued standing retries cannot call providers")
	exec("SAVEPOINT versionless_retry")
	exec("UPDATE pipeline_trigger_retry_attempts SET status='running' WHERE attempt_slug='retry-attempt'")
	exec("DELETE FROM pipeline_runs WHERE project_environment_id=81200 AND run_slug='retry-run'")
	execArgs(`
INSERT INTO pipeline_runs (project_id, project_environment_id, api_version, pipeline_slug, run_slug,
    source_environment_slug, status, duration_ms, step_slug, timeline, source_type, source_attempt_number,
    source_root_run_slug, source_retry_of_run_slug, source_schedule_trigger_slug, source_schedule_trigger_revision,
    source_schedule_scheduled_fire_at, source_schedule_actual_fire_at, worker_job_id,
    deployment_id, deployment_revision, deployment_resolution_digest)
VALUES (81200, 81200, 'v1', 'pipe', 'retry-run', 'env', 'running', 0, '', '{}', 'schedule', 2,
    $1, $1, 'machine-schedule', 2, $2, $2, $3, $4, 1, $5)
`, retryRoot.FireSlug, retryAt, retryJobID, deploymentID, captureDigest)
	require.False(t, bindRetryProvider(retryConnector), "an exact deployment capture with no materialized version cannot call providers")
	exec("ROLLBACK TO SAVEPOINT versionless_retry")
	exec("RELEASE SAVEPOINT versionless_retry")
	exec("UPDATE pipeline_trigger_retry_attempts SET status='running' WHERE attempt_slug='retry-attempt'")
	execArgs(`UPDATE pipeline_runs SET status='running', pipeline_version_id=81200, pipeline_version_spec_hash='fixture-version',
    timeline='{"revision":1}'::jsonb, deployment_id=$1, deployment_revision=1, deployment_resolution_digest='sha256:' || repeat('b',64)
WHERE project_environment_id=81200 AND run_slug='retry-run'`, deploymentID)
	require.False(t, bindRetryProvider(retryConnector), "the same version with another capture is forbidden")
	execArgs("UPDATE pipeline_runs SET deployment_resolution_digest=$1 WHERE project_environment_id=81200 AND run_slug='retry-run'", captureDigest)
	nativeRetryConnector := retryConnector
	nativeRetryConnector.StandingSchedule = false
	require.False(t, bindRetryProvider(nativeRetryConnector), "token-bound dispatch cannot claim a standing retry")
	require.True(t, bindRetryProvider(retryConnector))
	execArgs("UPDATE execution_requests SET state='running', lease_expires_at=now()+interval '1 minute' WHERE id=$1", retryRequest.String())
	readRetryProviderFacts := func() executionrequests.PipelineConnectorAuthorization {
		t.Helper()
		facts, err := requests.ClaimedPipelineConnectorAuthorization(ctx, tx, retryRequest, retryClaim, retryConnector, "standing", "standing")
		require.NoError(t, err)
		return facts
	}
	retryFacts := readRetryProviderFacts()
	require.Equal(t, machinePrincipal.PrincipalID, retryFacts.Pipeline.PrincipalID)
	require.Equal(t, "pipeline_triggers:81201", retryFacts.StandingUpdate.TargetID)
	execArgs(`UPDATE river_job SET args = args || '{"finalize_only":true}'::jsonb WHERE id=$1`, retryJobID)
	require.False(t, readRetryProviderFacts().Pipeline.Valid, "a finalizer cannot release credentials for a retry")
	execArgs("UPDATE river_job SET args = args - 'finalize_only' WHERE id=$1", retryJobID)
	require.True(t, readRetryProviderFacts().Pipeline.Valid)

	retryPublication := authorization.WithStandingScheduleRetryPublication(ctx, machineTarget, "retry-attempt", "retry-run", retryJobID, machinePrincipal.EventActor())
	published = false
	require.NoError(t, authorization.RunQueuedPublication(retryPublication, txManager, publish))
	require.True(t, published)
	resolved, err := authorization.FindStandingSchedulePin(retryPublication, tx, "fixture-version")
	require.NoError(t, err)
	require.Equal(t, capture, resolved)
	_, err = authorization.FindStandingSchedulePin(retryPublication, tx, "different-version")
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	wrongRetryActor := authorization.WithStandingScheduleRetryPublication(ctx, machineTarget, "retry-attempt", "retry-run", retryJobID, model.UserEventActor("standing-user"))
	published = false
	require.ErrorIs(t, authorization.RunQueuedPublication(wrongRetryActor, txManager, publish), authorization.ErrQueuedDelegationDenied)
	require.False(t, published)

	// A provider claim for a pinned schedule must match the capture even when the version is unchanged.
	execArgs(`UPDATE pipeline_schedule_fires SET version_policy='pinned', pinned_version_hash='fixture-version'
WHERE project_environment_id=81200 AND fire_slug=$1`, fireClaim.FireSlug)
	execArgs(`UPDATE pipeline_trigger_delegations d SET pinned_deployment_id=r.deployment_id,
    pinned_deployment_revision=r.deployment_revision, pinned_resolution_digest='sha256:' || repeat('b',64)
FROM pipeline_runs r WHERE r.project_environment_id=81200 AND r.run_slug=$1
    AND d.pipeline_trigger_id=81201 AND d.trigger_revision=2`, fireClaim.FireSlug)
	require.False(t, readProviderFacts().Pipeline.Valid, "a different digest for the same version cannot authorize a provider call")
	exec(`UPDATE pipeline_trigger_delegations SET pinned_resolution_digest='sha256:' || repeat('a',64), pinned_deployment_revision=2
WHERE pipeline_trigger_id=81201 AND trigger_revision=2`)
	require.False(t, readProviderFacts().Pipeline.Valid, "a different deployment revision cannot authorize a provider call")
	exec(`UPDATE pipeline_trigger_delegations SET pinned_deployment_revision=1
WHERE pipeline_trigger_id=81201 AND trigger_revision=2`)
	require.True(t, readProviderFacts().Pipeline.Valid, "the exact captured deployment remains authorized")

	// The still-active registration cannot use a permission that has been removed.
	exec(`DELETE FROM role_permissions rp USING permissions p
WHERE rp.permission_id=p.id AND rp.role_id=81200 AND (p.resource,p.action)=('pipelines','execute')`)
	_, err = authorization.CheckStandingTriggerDelegation(ctx, tx, machineTarget)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	_, err = authorization.CheckStandingScheduleRun(ctx, tx, machineTarget, fireClaim.FireSlug, jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	_, _, err = checkRetry(retryJobID)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	published = false
	require.ErrorIs(t, authorization.RunQueuedPublication(publication, txManager, publish), authorization.ErrQueuedAuthorityLost)
	require.False(t, published)
	require.ErrorIs(t, authorization.RunQueuedPublication(retryPublication, txManager, publish), authorization.ErrQueuedAuthorityLost)
	require.False(t, published)
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourcePipelines, readProviderFacts().Pipeline)
	require.NoError(t, err)
	require.False(t, allowed)
	allowed, err = authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourcePipelines, readRetryProviderFacts().Pipeline)
	require.NoError(t, err)
	require.False(t, allowed)
	exec(`INSERT INTO role_permissions (role_id,permission_id)
SELECT 81200,id FROM permissions WHERE (resource,action)=('pipelines','execute')`)
	exec(`DELETE FROM role_permissions rp USING permissions p
WHERE rp.permission_id=p.id AND rp.role_id=81200 AND (p.resource,p.action)=('pipeline_triggers','update')`)
	allowed, err = authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelineTriggers, readProviderFacts().StandingUpdate)
	require.NoError(t, err)
	require.False(t, allowed)
	exec(`INSERT INTO role_permissions (role_id,permission_id)
SELECT 81200,id FROM permissions WHERE (resource,action)=('pipeline_triggers','update')`)

	// Revocation and purge both keep the marker that bars native fallback.
	exec("UPDATE mcp_oauth_grants SET revoked_at=now() WHERE member_id=81200")
	user, err = queries.FindStandingTriggerDelegation(ctx, lookup)
	require.NoError(t, err)
	require.Equal(t, "member:81200", user.PrincipalID)
	require.Empty(t, user.UserSlug)
	exec("DELETE FROM mcp_oauth_grants WHERE member_id=81200")
	user, err = queries.FindStandingTriggerDelegation(ctx, lookup)
	require.NoError(t, err)
	require.Equal(t, "member:81200", user.PrincipalID)
	require.Empty(t, user.UserSlug)

	exec("UPDATE mcp_oauth_machine_clients SET operation_scope_keys='{}' WHERE client_id='standing-machine'")
	machine, err = queries.FindStandingTriggerDelegation(ctx, machineLookup)
	require.NoError(t, err)
	require.Empty(t, machine.ApiKeySlug)
	require.False(t, readProviderFacts().Pipeline.Valid)
	execArgs("UPDATE mcp_oauth_machine_clients SET operation_scope_keys=$1 WHERE client_id='standing-machine'", []string{machineScope})
	exec("UPDATE pipeline_triggers SET enabled=false, revision=3 WHERE id=81201")
	machine, err = queries.FindStandingTriggerDelegation(ctx, machineLookup)
	require.NoError(t, err)
	require.False(t, machine.CurrentRevision.Bool)
	require.Equal(t, "api_key:81200", machine.PrincipalID)
	machineLookup.TriggerRevision = 3
	_, err = queries.FindStandingTriggerDelegation(ctx, machineLookup)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	fire, err := repo.LoadClaimedScheduleFire(ctx, tx, fireRef)
	require.NoError(t, err)
	require.Equal(t, fireClaim.FireSlug, fire.FireSlug)
	require.True(t, fire.Trigger.StandingDelegated)
}

func standingDueTriggerSlugs(triggers []pipelinetriggers.DueScheduleTrigger) []slug.Slug {
	var slugs []slug.Slug
	for _, trigger := range triggers {
		if trigger.OrgSlug == "standing-fixture" && trigger.StandingDelegated {
			slugs = append(slugs, trigger.TriggerSlug)
		}
	}
	return slugs
}

type fixtureStandingPreflightPipeline struct {
	resolve func(version, digest *string) *pipelinesvc.ScheduledPreflightTarget
}

func (f fixtureStandingPreflightPipeline) ResolveScheduledPreflight(_ context.Context, _, _, _, _ slug.Slug, _ model.PipelineTriggerVersionPolicy, version, digest *string) (*pipelinesvc.ScheduledPreflightTarget, error) {
	return f.resolve(version, digest), nil
}

func (fixtureStandingPreflightPipeline) ValidateScheduledPreflight(context.Context, slug.Slug, slug.Slug, *pipelinespec.Pipeline) (*model.PipelineSchedulePreflightDiagnostic, error) {
	return nil, nil //nolint:nilnil // Successful validation has no diagnostic.
}

type fixtureStandingSchemaProvider func(context.Context, datasourcessvc.SchemaIntrospectionRequest) ([]byte, error)

func (f fixtureStandingSchemaProvider) IntrospectSchema(ctx context.Context, request datasourcessvc.SchemaIntrospectionRequest) ([]byte, error) {
	return f(ctx, request)
}
