package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	internaluuid "github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/retention"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

const completionFixtureMaterialization = `{"targets":[{"data_source":"completion-connector"}]}`

type completionPersistenceValidator struct{}

func (completionPersistenceValidator) ValidateCompletionExecutionContext(context.Context, slug.Slug, slug.Slug, slug.Slug, *model.PipelineCompletionSnapshot) error {
	return nil
}

func assertStandingCompletionConnectorClaim(ctx context.Context, t *testing.T, pool *pgxpool.Pool, org slug.Slug, environmentID, jobID int64, scope string, machine bool) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) }()

	// Relax the fixture's immutability trigger inside this rolled-back transaction to exercise both ownership checks.
	_, err = tx.Exec(ctx, `ALTER TABLE pipeline_runs DISABLE TRIGGER pipeline_runs_reject_deployment_rewrite`)
	require.NoError(t, err)
	requestID, claimID := internaluuid.New(), internaluuid.New()
	_, err = tx.Exec(ctx, `WITH saved AS (
    INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
    SELECT id,'completion-connector-key','static_secret','http','active','synthetic'::bytea FROM organizations WHERE slug=$1
    RETURNING id,organization_id
), source AS (
    INSERT INTO data_sources (organization_id,credential_id,slug,name,type,config,is_active)
    SELECT organization_id,id,'completion-connector','Synthetic completion source','http','{}',true FROM saved
    RETURNING id,organization_id
)
INSERT INTO execution_requests (id,claim_token,organization_id,data_source_id,kind,request_ciphertext,deadline_at,expires_at)
SELECT $2,$3,organization_id,id,'delegated_pipeline_connector','synthetic',now()+interval '10 minutes',now()+interval '1 hour' FROM source`, org, requestID.String(), claimID.String())
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE pipeline_runs SET status='running' WHERE worker_job_id=$1 AND project_environment_id=$2`, jobID, environmentID)
	require.NoError(t, err)
	digest := sha256.Sum256([]byte("{}"))
	target := executionrequests.PipelineConnectorTarget{
		JobID: jobID, Source: "completion-connector", Credential: "completion-connector-key", Type: model.DataSourceTypeHTTP,
		ConfigDigest: hex.EncodeToString(digest[:]),
	}
	require.NoError(t, tx.QueryRow(ctx, `SELECT source.connection_test_revision, source.read_only, credential.updated_at
FROM data_sources source JOIN credentials credential ON credential.id=source.credential_id
JOIN organizations org ON org.id=source.organization_id WHERE org.slug=$1 AND source.slug=$2`, org, target.Source).
		Scan(&target.ConnectionRevision, &target.ReadOnly, &target.CredentialRevision))
	requests := executionrequests.Repository{}
	bound, err := requests.BindDelegatedPipelineConnector(ctx, tx, requestID, target)
	require.NoError(t, err)
	require.False(t, bound, "a token-bound request cannot borrow a standing completion origin")
	target.StandingSchedule = true
	bound, err = requests.BindDelegatedPipelineConnector(ctx, tx, requestID, target)
	require.NoError(t, err)
	require.False(t, bound, "standing completion requires the exact claimed attempt")
	require.NoError(t, tx.QueryRow(ctx, "SELECT attempt, attempted_at FROM river_job WHERE id=$1", jobID).
		Scan(&target.CompletionAttempt, &target.CompletionAttemptedAt))
	bound, err = requests.BindDelegatedPipelineConnector(ctx, tx, requestID, target)
	require.NoError(t, err)
	require.True(t, bound)
	_, err = tx.Exec(ctx, `UPDATE execution_requests SET state='running', lease_expires_at=now()+interval '1 minute' WHERE id=$1`, requestID.String())
	require.NoError(t, err)
	readClaim := func(claim internaluuid.UUID) executionrequests.PipelineConnectorAuthorization {
		t.Helper()
		facts, err := requests.ClaimedPipelineConnectorAuthorization(ctx, tx, requestID, claim, target, "standing", "standing")
		require.NoError(t, err)
		return facts
	}
	facts := readClaim(claimID)
	require.Equal(t, scope, facts.StandingScope)
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Execute, model.ResourcePipelines, facts.Pipeline)
	require.NoError(t, err)
	require.True(t, allowed)
	allowed, err = authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelineTriggers, facts.StandingCompletion)
	require.NoError(t, err)
	require.True(t, allowed)
	if machine {
		require.Equal(t, fmt.Sprintf("project_environments:%d", environmentID), facts.StandingCompletion.TargetID)
		allowed, err = authorization.CanWithResolvedFacts(ctx, model.Create, model.ResourcePipelineTriggers, facts.StandingCompletion)
		require.NoError(t, err)
		require.True(t, allowed)
	} else {
		require.True(t, strings.HasPrefix(facts.StandingCompletion.TargetID, "pipeline_triggers:"))
	}
	for _, read := range []model.AuthorizationFacts{facts.StandingCompletionUpstream, facts.StandingCompletionDownstream} {
		require.Equal(t, facts.Pipeline.PrincipalID, read.PrincipalID)
		allowed, err := authorization.CanWithResolvedFacts(ctx, model.Read, model.ResourcePipelines, read)
		require.NoError(t, err)
		require.True(t, allowed)
	}
	require.False(t, readClaim(internaluuid.New()).Pipeline.Valid)
	_, err = tx.Exec(ctx, "UPDATE river_job SET attempted_at=attempted_at+interval '1 second' WHERE id=$1", jobID)
	require.NoError(t, err)
	require.False(t, readClaim(claimID).Pipeline.Valid, "a re-claim with the same attempt number cannot use the old connector request")
	_, err = tx.Exec(ctx, "UPDATE river_job SET attempted_at=$2 WHERE id=$1", jobID, target.CompletionAttemptedAt)
	require.NoError(t, err)
	owner := dbgen.HasOwnedStandingCompletionRunParams{
		JobID: jobID, Attempt: target.CompletionAttempt,
		AttemptedAt: postgres.ToTimestamptz(target.CompletionAttemptedAt),
	}
	require.NoError(t, tx.QueryRow(ctx, `SELECT snapshot_id, execution_args FROM standing_completion_job_bindings WHERE job_id=$1`, jobID).
		Scan(&owner.SnapshotID, &owner.ExecutionArgs))
	_, err = tx.Exec(ctx, `UPDATE pipeline_runs SET deployment_revision=deployment_revision+1 WHERE worker_job_id=$1`, jobID)
	require.NoError(t, err)
	owned, err := dbgen.New(tx).HasOwnedStandingCompletionRun(ctx, owner)
	require.NoError(t, err)
	require.False(t, owned, "the worker cannot change the captured deployment revision")
	require.False(t, readClaim(claimID).Pipeline.Valid, "the provider claim cannot change the captured deployment revision")
	_, err = tx.Exec(ctx, `UPDATE pipeline_runs SET deployment_revision=deployment_revision-1 WHERE worker_job_id=$1`, jobID)
	require.NoError(t, err)
	require.True(t, readClaim(claimID).Pipeline.Valid)
	if machine {
		_, err := tx.Exec(ctx, `DELETE FROM role_permissions rp USING roles r,organizations o,permissions p
WHERE rp.role_id=r.id AND r.organization_id=o.id AND rp.permission_id=p.id
AND o.slug=$1 AND r.slug='standing-completion-machine' AND (p.resource,p.action)=('pipelines','read')`, org)
		require.NoError(t, err)
		facts := readClaim(claimID)
		for _, read := range []model.AuthorizationFacts{facts.StandingCompletionUpstream, facts.StandingCompletionDownstream} {
			allowed, err := authorization.CanWithResolvedFacts(ctx, model.Read, model.ResourcePipelines, read)
			require.NoError(t, err)
			require.False(t, allowed)
		}
	}
	var runSlug string
	require.NoError(t, tx.QueryRow(ctx, `SELECT run_slug FROM pipeline_runs WHERE worker_job_id=$1`, jobID).Scan(&runSlug))
	_, err = tx.Exec(ctx, `UPDATE river_job SET state='completed', finalized_at=now() WHERE id=$1`, jobID)
	require.NoError(t, err)
	interrupted := func(want bool) {
		t.Helper()
		rows, err := dbgen.New(tx).ListInterruptedPipelineRunsForSystem(ctx, postgres.ToTimestamptz(time.Now().Add(time.Hour)))
		require.NoError(t, err)
		for _, row := range rows {
			if row.OrgSlug == org && row.RunSlug == runSlug {
				require.True(t, want, "misrouted attempts must not reach reconciliation")
				require.True(t, row.Delegated)
				return
			}
		}
		require.False(t, want, "exact interrupted standing attempt must reach reconciliation")
	}
	interrupted(true)
	_, err = tx.Exec(ctx, `UPDATE river_job SET queue=$2 WHERE id=$1`, jobID, jobs.PipelineRunQueue)
	require.NoError(t, err)
	interrupted(false)
	_, err = tx.Exec(ctx, `UPDATE river_job SET queue=$2, args=args-'standing_completion' WHERE id=$1`, jobID, jobs.StandingCompletionRunQueue)
	require.NoError(t, err)
	interrupted(false)
}

func TestCompletionResourcesSnapshotsRevocationAndRetention(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL")
	}
	pool := openIntegrationPool(t)
	ctx := t.Context()
	suffix := uuid.NewString()
	org, project, environment := slug.Slug("completion-"+suffix), defaultProjectSlug, slug.Slug("local")
	env := seedCompletionSource(t, pool, org, project, environment, "upstream")
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	actorSlug := slug.Slug("completion-author-" + suffix)
	exec(`INSERT INTO users(slug,email,role,verified_at) VALUES($1,$2,'user',NOW())`, actorSlug, string(actorSlug)+"@example.test")
	t.Cleanup(func() {
		_, err := pool.Exec(context.WithoutCancel(ctx), `DELETE FROM users WHERE slug=$1`, actorSlug)
		require.NoError(t, err)
	})
	exec(`INSERT INTO roles(organization_id,slug,name) SELECT id,'completion-owner','Completion owner' FROM organizations WHERE slug=$1`, org)
	exec(`INSERT INTO organization_members(organization_id,user_id,role_id) SELECT o.id,u.id,r.id FROM organizations o JOIN roles r ON r.organization_id=o.id CROSS JOIN users u WHERE o.slug=$1 AND u.slug=$2 AND r.slug='completion-owner'`, org, actorSlug)
	exec(`INSERT INTO permissions(resource,action) VALUES('*','*') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p WHERE o.slug=$1 AND r.slug='completion-owner' AND p.resource='*' AND p.action='*'`, org)
	exec(`INSERT INTO pipeline_specs(project_id,slug,name,spec_hash,spec_jsonb,source_path,source_ref,last_applied_commit) SELECT project_id,'downstream','Downstream','hash-v2','{}'::jsonb,'pipelines/downstream.json','refs/heads/main',repeat('0',40) FROM project_environments WHERE id=$1`, env)
	exec(`INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_hash) SELECT project_id,'downstream','hash-v2' FROM project_environments WHERE id=$1`, env)
	// These bytes isolate SQL snapshot identity. Actual materialization validation
	// is covered with the real pipeline service in deployment_resolution_test.
	exec(`INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization) SELECT project_id,'downstream','compiled-v2','hash-v2',1,'compiled'::bytea FROM project_environments WHERE id=$1`, env)
	exec(`INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization) SELECT project_id,id,'downstream','compiled-v2','resolution-v2',$2::bytea FROM project_environments WHERE id=$1`, env, []byte(completionFixtureMaterialization))
	exec(`INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,current_version_id,current_resolution_digest,deployed_by_actor_type) SELECT pe.project_id,pe.id,'downstream',v.id,'resolution-v2','user' FROM project_environments pe JOIN pipeline_versions v ON v.project_id=pe.project_id AND v.pipeline_slug='downstream' AND v.spec_hash='hash-v2' WHERE pe.id=$1`, env)
	txm := postgres.NewTransactionManager(pool)
	svc := pipelinetriggersvc.New(true, txm, pipelinetriggers.NewRepository(), completionPersistenceValidator{}, eventtest.NewProducer(nil), nil)
	actor := model.UserEventActor(actorSlug)
	input := model.NewPipelineTrigger{
		Name: "After upstream", Slug: "after-upstream", Type: model.PipelineTriggerTypeCompletion, Enabled: true, PipelineSlug: "downstream",
		VersionPolicy:    model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed},
		RetryPolicy:      model.PipelineTriggerRetryPolicy{MaxAttempts: 1, BackoffStrategy: model.PipelineTriggerBackoffStrategyNone},
		CompletionConfig: &model.PipelineTriggerCompletionConfig{UpstreamPipelineSlug: "upstream", Condition: model.PipelineCompletionConditionSuccess, ExecutionGrantEnabled: true},
	}
	trigger, err := svc.CreatePipelineTrigger(ctx, org, project, environment, input, actor)
	require.NoError(t, err)
	require.EqualValues(t, 1, trigger.Revision)
	require.Equal(t, input.CompletionConfig, trigger.CompletionConfig)
	point, err := svc.GetPipelineTrigger(ctx, org, project, environment, trigger.Slug)
	require.NoError(t, err)
	require.Equal(t, trigger.CompletionConfig, point.CompletionConfig)
	t.Run("webhook rotation rejects a retargeted trigger", func(t *testing.T) {
		exec(`INSERT INTO pipeline_triggers(project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,version_policy,receiver_id,webhook_verification_strategy,webhook_input_mappings,created_by_actor_type,updated_by_actor_type)
        SELECT pe.project_id,pe.id,s.id,s.slug,'hook','Hook','webhook','latest_deployed',$2,'hmac_sha256','[]','system','system'
        FROM project_environments pe JOIN pipeline_specs s ON s.project_id=pe.project_id AND s.slug='downstream' WHERE pe.id=$1`, env, suffix)
		auth, err := authorization.New(nil, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
			return authstore.Resolve(ctx, pool, org, user, key, target)
		})
		require.NoError(t, err)
		decision := authorization.WithDecisionScope(ctx)
		input := authorization.Input{
			OrgSlug: &org, UserSlug: actorSlug, Source: authorization.SourceSession, Operation: "rotatePipelineWebhookSecret",
			Action: model.Update, Resource: model.ResourcePipelineTriggers, Target: model.AuthorizationTarget{Kind: "pipeline_triggers", Slug: "hook", ProjectSlug: project, EnvironmentSlug: environment},
		}
		allowed, err := auth.Can(decision, input)
		require.NoError(t, err)
		require.True(t, allowed)
		input.Action, input.Resource, input.Target.Kind, input.Target.Slug = model.Execute, model.ResourcePipelines, "deployed_pipelines", "downstream"
		allowed, err = auth.Can(decision, input)
		require.NoError(t, err)
		require.True(t, allowed)
		retarget := `UPDATE pipeline_triggers t SET pipeline_id=s.id,pipeline_slug=s.slug,revision=t.revision+1
        FROM pipeline_specs s WHERE t.project_environment_id=$1 AND t.slug='hook' AND s.project_id=t.project_id AND s.slug=$2`
		exec(retarget, env, "upstream")
		secret, err := svc.RotatePipelineWebhookSecret(decision, org, project, environment, "hook", actor, nil)
		require.ErrorContains(t, err, "The authorized principal or target changed")
		require.Empty(t, secret)

		// Commit a retarget after the write transaction has rechecked both decisions.
		// The credential writer locks the trigger in that same repeatable-read transaction.
		exec(retarget, env, "downstream")
		credentialService, err := credentialssvc.New(txm, credentials.New(), testutil.NewFakeEncryptor(), nil, clock.New(), false)
		require.NoError(t, err)
		rotation := pipelinetriggersvc.New(true, txm, pipelinetriggers.NewRepository(), completionPersistenceValidator{}, eventtest.NewProducer(nil), credentialService)
		postgres.AddTransactionCheck(decision, func(ctx context.Context, _ postgres.DBTX) error {
			competing, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := pool.Exec(competing, retarget, env, "upstream")
			return err
		})
		secret, err = rotation.RotatePipelineWebhookSecret(decision, org, project, environment, "hook", actor, nil)
		var serialization *pgconn.PgError
		require.ErrorAs(t, err, &serialization)
		require.Equal(t, "40001", serialization.Code)
		require.Empty(t, secret)
		var versions int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_webhook_secret_versions v JOIN pipeline_triggers t ON t.id=v.pipeline_trigger_id WHERE t.project_environment_id=$1 AND t.slug='hook'`, env).Scan(&versions))
		require.Zero(t, versions)
	})
	t.Run("webhook rotation confirmation can only apply once", func(t *testing.T) {
		credentialService, err := credentialssvc.New(txm, credentials.New(), testutil.NewFakeEncryptor(), nil, clock.New(), false)
		require.NoError(t, err)
		rotation := pipelinetriggersvc.New(true, txm, pipelinetriggers.NewRepository(), completionPersistenceValidator{}, eventtest.NewProducer(nil), credentialService)
		for version := 1; version <= 2; version++ {
			hook, err := rotation.GetPipelineTrigger(t.Context(), org, project, environment, "hook")
			require.NoError(t, err)
			tag := pipelinetriggersvc.WebhookSecretRotationETag(hook)
			require.NotEmpty(t, tag)
			losing := postgres.WithTransactionChecks(t.Context())
			postgres.AddTransactionCheck(losing, func(ctx context.Context, tx postgres.DBTX) error {
				// Pin the old snapshot before the second confirmation commits.
				var versions int
				err := tx.QueryRow(ctx, `SELECT count(*) FROM pipeline_webhook_secret_versions v
					JOIN pipeline_triggers t ON t.id=v.pipeline_trigger_id WHERE t.project_environment_id=$1 AND t.slug='hook'`, env).Scan(&versions)
				require.NoError(t, err)
				require.Equal(t, version-1, versions)
				//nolint:contextcheck // The competing request must start an independent transaction.
				winner, err := rotation.RotatePipelineWebhookSecret(t.Context(), org, project, environment, "hook", actor, &tag)
				require.NoError(t, err)
				require.Equal(t, version, winner.KeyVersion)
				require.NotEmpty(t, winner.Value)
				return nil
			})
			concurrent, err := rotation.RotatePipelineWebhookSecret(losing, org, project, environment, "hook", actor, &tag)
			require.ErrorIs(t, err, pipelinetriggersvc.ErrWebhookSecretRotationChanged)
			var conflict *pgconn.PgError
			require.ErrorAs(t, err, &conflict)
			require.Contains(t, []string{"23505", "40001"}, conflict.Code)
			require.Empty(t, concurrent)

			replayed, err := rotation.RotatePipelineWebhookSecret(t.Context(), org, project, environment, "hook", actor, &tag)
			require.ErrorIs(t, err, pipelinetriggersvc.ErrWebhookSecretRotationChanged)
			require.Empty(t, replayed)
			hook, err = rotation.GetPipelineTrigger(t.Context(), org, project, environment, "hook")
			require.NoError(t, err)
			require.Equal(t, []int{version}, hook.WebhookConfig.EnabledKeyVersions)
		}
	})
	const insertClosedRun = `INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,ended_at)
            SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,$2,source_environment_slug,'succeeded',0,'fetch','{}','manual',$2,NOW() FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template'`
	closeRoot := func(root string) int {
		t.Helper()
		exec(insertClosedRun, env, root)
		var id int
		require.NoError(t, pool.QueryRow(ctx, `SELECT id FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug=$2 AND trigger_slug='after-upstream'`, env, root).Scan(&id))
		return id
	}
	t.Run("artifact closure fences legacy edits and captures only the closing receipt", func(t *testing.T) {
		testArtifactCompletionClosure(t, pool, env)
	})
	t.Run("a different trigger revision cannot supply the captured trigger grant", func(t *testing.T) {
		var pendingTarget, acceptedTarget string
		err := pool.QueryRow(ctx, `SELECT
			COALESCE(pipeline_completion_scoped_authority(pe.organization_id, pe.id, captured.config, false)#>>'{scoped,trigger,target_id}', ''),
			COALESCE(pipeline_completion_scoped_authority(pe.organization_id, pe.id, captured.config, true)#>>'{scoped,trigger,target_id}', '')
			FROM project_environments pe JOIN pipeline_triggers t ON t.project_environment_id=pe.id
			CROSS JOIN LATERAL (SELECT to_jsonb(t) || jsonb_build_object('revision', t.revision-1) AS config) captured
			WHERE pe.id=$1 AND t.slug=$2`, env, trigger.Slug).Scan(&pendingTarget, &acceptedTarget)
		require.NoError(t, err)
		require.Empty(t, pendingTarget)
		require.Empty(t, acceptedTarget)
	})
	t.Run("standing completion revisions cannot use native editor authority", func(t *testing.T) {
		for _, principal := range []struct {
			name, id string
			grant    *int64
			machine  *string
		}{
			{name: "user", id: "member:9001", grant: new(int64(9001))},
			{name: "machine", id: "api_key:9002", machine: new("synthetic-completion-machine")},
		} {
			t.Run(principal.name, func(t *testing.T) {
				exec(`INSERT INTO pipeline_trigger_delegations(
					pipeline_trigger_id,trigger_revision,operation,operation_scope_key,issuer,audience,user_grant_id,machine_client_id,principal_id)
					SELECT id,revision+1,'updatePipelineTrigger','fixture-scope','fixture-issuer','fixture-audience',$3,$4,$5
					FROM pipeline_triggers WHERE project_environment_id=$1 AND slug=$2`,
					env, trigger.Slug, principal.grant, principal.machine, principal.id)
				const deleteBinding = `DELETE FROM pipeline_trigger_delegations d USING pipeline_triggers t
					WHERE d.pipeline_trigger_id=t.id AND t.project_environment_id=$1 AND t.slug=$2`
				t.Cleanup(func() {
					_, err := pool.Exec(ctx, deleteBinding, env, trigger.Slug)
					require.NoError(t, err)
				})

				existing := closeRoot("native-before-standing-" + principal.name)
				_, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, existing)
				require.NoError(t, err, "an unrelated revision does not affect native completion")
				var standing bool
				require.NoError(t, pool.QueryRow(ctx, `SELECT trigger_configuration ? 'standing_delegated'
					FROM pipeline_completion_snapshots WHERE id=$1`, existing).Scan(&standing))
				require.False(t, standing)

				exec(`UPDATE pipeline_trigger_delegations d SET trigger_revision=t.revision FROM pipeline_triggers t
					WHERE d.pipeline_trigger_id=t.id AND t.project_environment_id=$1 AND t.slug=$2`, env, trigger.Slug)
				existingSnapshot, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, existing)
				require.ErrorContains(t, err, "authority_revoked")
				require.Equal(t, "refused", existingSnapshot.State)

				newID := closeRoot("closure-with-standing-" + principal.name)
				newSnapshot, err := pipelinetriggers.NewRepository().LoadCompletionSnapshot(ctx, pool, org, project, environment, newID)
				require.NoError(t, err)
				require.Equal(t, "refused", newSnapshot.State)
				require.Equal(t, "authority_revoked", newSnapshot.DecisionReason)
				require.NotNil(t, newSnapshot.StandingOrigin)
				require.Positive(t, newSnapshot.StandingOrigin.UpstreamPipelineID)
				require.False(t, newSnapshot.ClosureAuthority.Valid)
				require.False(t, newSnapshot.CurrentAuthority.Valid)
				denied, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, newID)
				require.ErrorContains(t, err, "authority_revoked")
				require.Equal(t, "refused", denied.State)

				tx, err := pool.Begin(ctx)
				require.NoError(t, err)
				defer func() { require.NoError(t, tx.Rollback(ctx)) }()
				var exactBinding, otherBinding bool
				const bindingsAtRevision = `SELECT
					pipeline_completion_has_standing_origin(s.organization_id, s.project_environment_id, s.trigger_id, s.trigger_revision),
					pipeline_completion_has_standing_origin(s.organization_id, s.project_environment_id, s.trigger_id, s.trigger_revision+1)
					FROM pipeline_completion_snapshots s WHERE s.id=$1`
				require.NoError(t, tx.QueryRow(ctx, bindingsAtRevision, newID).Scan(&exactBinding, &otherBinding))
				require.True(t, exactBinding)
				require.False(t, otherBinding, "a current standing revision cannot classify a different revision")
				_, err = tx.Exec(ctx, `UPDATE pipeline_triggers SET revision=revision+1 WHERE project_environment_id=$1 AND slug=$2`, env, trigger.Slug)
				require.NoError(t, err)
				require.NoError(t, tx.QueryRow(ctx, bindingsAtRevision, newID).Scan(&exactBinding, &otherBinding))
				require.True(t, exactBinding, "a historical revision keeps its own binding")
				require.False(t, otherBinding)
				_, err = tx.Exec(ctx, `DELETE FROM pipeline_triggers WHERE project_environment_id=$1 AND slug=$2`, env, trigger.Slug)
				require.NoError(t, err)
				var liveBinding, wouldUseEditor, usesEditor bool
				require.NoError(t, tx.QueryRow(ctx, `SELECT
					s.trigger_configuration @> '{"standing_delegated":true}'::jsonb,
					pipeline_completion_has_standing_origin(s.organization_id, s.project_environment_id, s.trigger_id, s.trigger_revision),
					(pipeline_completion_scoped_authority(s.organization_id, s.project_environment_id,
						s.trigger_configuration - 'standing_delegated', true)->>'valid')::boolean,
					(pipeline_completion_scoped_authority(s.organization_id, s.project_environment_id,
						s.trigger_configuration, true)->>'valid')::boolean
					FROM pipeline_completion_snapshots s WHERE s.id=$1`, newID).Scan(&standing, &liveBinding, &wouldUseEditor, &usesEditor))
				require.True(t, standing)
				require.False(t, liveBinding, "the trigger deletion cascades to its binding")
				require.True(t, wouldUseEditor, "the native editor still has authority")
				require.False(t, usesEditor, "deleting the trigger must not restore native editor authority")

				_, err = tx.Exec(ctx, `UPDATE pipeline_completion_snapshots
					SET trigger_configuration=trigger_configuration - 'standing_delegated' WHERE id=$1`, newID)
				require.ErrorContains(t, err, "completion execution identity is immutable")
			})
		}
	})
	t.Run("standing completion queues work with the originating authorization", func(t *testing.T) {
		const issuer, audience = "https://issuer.example.test", "https://resource.example.test"
		const createOperation, updateOperation = "createPipelineTrigger", "updatePipelineTrigger"
		exec := func(t *testing.T, statement string, args ...any) {
			t.Helper()
			_, err := pool.Exec(ctx, statement, args...)
			require.NoError(t, err)
		}
		userScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, updateOperation)
		machineScope := authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, createOperation)
		require.NotEmpty(t, userScope)
		require.NotEmpty(t, machineScope)
		var userGrant int64
		require.NoError(t, pool.QueryRow(ctx, `INSERT INTO mcp_oauth_grants
			(issuer,audience,client_id,member_id,authentication_version,operation_scope_keys,expires_at)
			SELECT $1,$2,'completion-fixture',m.id,u.authentication_version,ARRAY[$4::text],now()+interval '1 hour'
			FROM organization_members m JOIN users u ON u.id=m.user_id WHERE u.slug=$3
			RETURNING grant_id`, issuer, audience, actorSlug, userScope).Scan(&userGrant))
		machine := "completion-machine-" + suffix
		machineSlug := slug.Slug(machine)
		exec(t, `INSERT INTO roles (organization_id,slug,name)
			SELECT id,'standing-completion-machine','Standing completion machine' FROM organizations WHERE slug=$1`, org)
		exec(t, `INSERT INTO permissions (resource,action)
			VALUES ('pipeline_triggers','create'),('pipeline_triggers','update'),('pipelines','execute'),('pipelines','read') ON CONFLICT DO NOTHING`)
		exec(t, `INSERT INTO role_permissions (role_id,permission_id)
			SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p
			WHERE o.slug=$1 AND r.slug='standing-completion-machine'
				AND (p.resource,p.action) IN (('pipeline_triggers','create'),('pipeline_triggers','update'),('pipelines','execute'),('pipelines','read'))`, org)
		exec(t, `WITH key AS (
			INSERT INTO api_keys (organization_id,name,slug,token_hash,token_prefix,role_id)
			SELECT o.id,'Completion machine',$4::text,$4::text,'fixture',r.id
			FROM organizations o JOIN roles r ON r.organization_id=o.id
			WHERE o.slug=$3 AND r.slug='standing-completion-machine'
			RETURNING id,token_hash)
			INSERT INTO mcp_oauth_machine_clients
				(issuer,audience,client_id,client_secret_hash,api_key_id,api_key_token_hash,operation_scope_keys,expires_at)
			SELECT $1,$2,$4::text,repeat('b',64),id,token_hash,ARRAY[$5::text],now()+interval '1 hour' FROM key`,
			issuer, audience, org, machine, machineScope)
		bindings := []struct {
			name, scope, operation string
			actor                  model.EventActor
			grant                  *int64
			client                 *string
			revoke                 func(*testing.T)
		}{
			{"user", userScope, updateOperation, actor, &userGrant, nil, func(t *testing.T) {
				exec(t, `UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1`, userGrant)
			}},
			{"machine", machineScope, createOperation, model.APIKeyEventActor(machineSlug), nil, &machine, func(t *testing.T) {
				exec(t, `UPDATE mcp_oauth_machine_clients SET revoked_at=now() WHERE (issuer,audience,client_id)=($1,$2,$3)`, issuer, audience, machine)
			}},
		}
		executor, producer := newCompletionTestExecutor(t, pool)
		repo := pipelinetriggers.NewRepository()
		dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, repo, svc, executor, producer)
		require.NoError(t, err)
		worker := consumer.NewPipelineRunExecutionWorker(dispatcher, slog.New(slog.DiscardHandler))
		for _, fixture := range bindings {
			t.Run(fixture.name, func(t *testing.T) {
				exec(t, `INSERT INTO pipeline_trigger_delegations(
					pipeline_trigger_id,trigger_revision,operation,operation_scope_key,issuer,audience,user_grant_id,machine_client_id,principal_id)
					SELECT t.id,t.revision,$3,$4,$5,$6,$7,$8,
						CASE WHEN $7::bigint IS NOT NULL THEN 'member:'||g.member_id ELSE 'api_key:'||c.api_key_id END
					FROM pipeline_triggers t
					LEFT JOIN mcp_oauth_grants g ON g.grant_id=$7
					LEFT JOIN mcp_oauth_machine_clients c ON (c.issuer,c.audience,c.client_id)=($5,$6,$8)
					WHERE t.project_environment_id=$1 AND t.slug=$2`,
					env, trigger.Slug, fixture.operation, fixture.scope, issuer, audience, fixture.grant, fixture.client)
				t.Cleanup(func() {
					_, err := pool.Exec(ctx, `DELETE FROM pipeline_trigger_delegations d USING pipeline_triggers tr
						WHERE d.pipeline_trigger_id=tr.id AND tr.project_environment_id=$1 AND tr.slug=$2`, env, trigger.Slug)
					require.NoError(t, err)
				})
				id := closeRoot("standing-accepted-" + fixture.name)
				admitted, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, id)
				require.NoError(t, err)
				require.Equal(t, fixture.actor, admitted.StandingOrigin.Actor)
				require.NoError(t, dispatcher.Dispatch(ctx))
				var raw []byte
				var state, queue, actorType string
				var runActor slug.Slug
				var jobID int64
				require.NoError(t, pool.QueryRow(ctx, `SELECT snapshot.state, snapshot.execution_args, job.queue, run.source_actor_type, run.source_actor_slug, job.id
					FROM pipeline_completion_snapshots snapshot
					JOIN pipeline_runs run ON (run.project_environment_id,run.run_slug)=(snapshot.project_environment_id,snapshot.child_run_slug)
					JOIN river_job job ON job.id=run.worker_job_id WHERE snapshot.id=$1`, id).
					Scan(&state, &raw, &queue, &actorType, &runActor, &jobID))
				require.Equal(t, "accepted", state)
				require.Equal(t, jobs.StandingCompletionRunQueue, queue)
				require.Equal(t, fixture.actor.Type.String(), actorType)
				require.Equal(t, *fixture.actor.Slug, runActor)
				var args jobs.PipelineRunExecutionArgs
				require.NoError(t, json.Unmarshal(raw, &args))
				require.True(t, args.StandingCompletion)
				require.Equal(t, fixture.actor, args.Actor)
				previousJob := jobID
				const boundJob = `SELECT worker_job_id FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug=$2`
				exec(t, `UPDATE river_job SET state='completed', finalized_at=now(), queue=$2 WHERE id=$1`, previousJob, jobs.PipelineRunQueue)
				require.NoError(t, dispatcher.Dispatch(ctx))
				require.NoError(t, pool.QueryRow(ctx, boundJob, env, args.RunSlug).Scan(&jobID))
				require.Equal(t, previousJob, jobID, "a misrouted worker never authorizes replacement")
				exec(t, `UPDATE river_job SET queue=$2 WHERE id=$1`, previousJob, jobs.StandingCompletionRunQueue)
				require.NoError(t, dispatcher.Dispatch(ctx))
				require.NoError(t, pool.QueryRow(ctx, boundJob, env, args.RunSlug).Scan(&jobID))
				require.NotEqual(t, previousJob, jobID, "River must enqueue a new worker after terminal completion")
				var repairedArgs []byte
				require.NoError(t, pool.QueryRow(ctx, `SELECT args FROM river_job WHERE id=$1 AND queue=$2 AND state='available'`, jobID, queue).Scan(&repairedArgs))
				require.JSONEq(t, string(raw), string(repairedArgs))
				require.NoError(t, dispatcher.Dispatch(ctx))
				var retainedJob int64
				require.NoError(t, pool.QueryRow(ctx, boundJob, env, args.RunSlug).Scan(&retainedJob))
				require.Equal(t, jobID, retainedJob, "repair cannot replace an available worker")
				queries := dbgen.New(pool)
				claimedAt := time.Now().UTC().Truncate(time.Microsecond)
				owned := dbgen.HasOwnedStandingCompletionRunParams{
					JobID: jobID, ExecutionArgs: raw, SnapshotID: int64(id),
					Attempt: 1, AttemptedAt: postgres.ToTimestamptz(claimedAt),
				}
				expectOwner := func(params dbgen.HasOwnedStandingCompletionRunParams, want bool) {
					t.Helper()
					bound, err := queries.HasOwnedStandingCompletionRun(ctx, params)
					require.NoError(t, err)
					require.Equal(t, want, bound)
				}
				expectOwner(owned, false)
				exec(t, `UPDATE river_job SET state='running', attempt=1, attempted_at=$2 WHERE id=$1`, jobID, claimedAt)
				workerCtx := authorization.WithQueuedJobQueue(authorization.WithQueuedJobID(ctx, jobID), jobs.StandingCompletionRunQueue)
				workerCtx = authorization.WithStandingCompletionClaim(workerCtx, authorization.StandingCompletionClaim{Attempt: 1, AttemptedAt: claimedAt})
				expectOwner(owned, true)
				nextClaim := claimedAt.Add(time.Second)
				exec(t, `UPDATE river_job SET attempt=2, attempted_at=$2 WHERE id=$1`, jobID, nextClaim)
				expectOwner(owned, false)
				require.ErrorIs(t, dispatcher.ExecuteQueuedPipelineRun(workerCtx, args), authorization.ErrQueuedDelegationDenied)
				newOwner := owned
				newOwner.Attempt, newOwner.AttemptedAt = 2, postgres.ToTimestamptz(nextClaim)
				expectOwner(newOwner, true)
				exec(t, `UPDATE river_job SET attempt=1, attempted_at=$2 WHERE id=$1`, jobID, claimedAt)
				expectOwner(owned, true)
				wrongSnapshot := owned
				wrongSnapshot.SnapshotID++
				expectOwner(wrongSnapshot, false)
				tampered := args
				tampered.Source.Summary = "Other execution"
				tamperedPayload, err := json.Marshal(tampered)
				require.NoError(t, err)
				exec(t, `UPDATE river_job SET args=$2 WHERE id=$1`, jobID, tamperedPayload)
				tamperedJob := owned
				tamperedJob.ExecutionArgs = tamperedPayload
				expectOwner(tamperedJob, false)
				require.ErrorIs(t, dispatcher.ExecuteQueuedPipelineRun(workerCtx, tampered), authorization.ErrQueuedDelegationDenied)
				exec(t, `UPDATE river_job SET args=$2 WHERE id=$1`, jobID, raw)
				require.ErrorIs(t, executor.ExecuteCompletionPipelineRun(ctx, args, svc), authorization.ErrQueuedDelegationDenied)
				nativeArgs := args
				nativeArgs.StandingCompletion = false
				require.ErrorIs(t, executor.ExecuteCompletionPipelineRun(ctx, nativeArgs, svc), authorization.ErrQueuedDelegationDenied)
				var runState string
				require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM pipeline_runs WHERE worker_job_id=$1`, jobID).Scan(&runState))
				require.Equal(t, "queued", runState)
				assertStandingCompletionConnectorClaim(ctx, t, pool, org, env, jobID, fixture.scope, fixture.client != nil)
				if fixture.client != nil {
					for _, action := range []string{"create", "update"} {
						liveDenied := closeRoot("standing-environment-" + action + "-live-denial")
						exec(t, `DELETE FROM role_permissions rp USING roles r,organizations o,permissions p
							WHERE rp.role_id=r.id AND r.organization_id=o.id AND rp.permission_id=p.id
							AND o.slug=$1 AND r.slug='standing-completion-machine' AND (p.resource,p.action)=('pipeline_triggers',$2)`, org, action)
						_, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, liveDenied)
						require.ErrorContains(t, err, "authority_revoked", "live authority needs both environment permissions")
						atClosure := closeRoot("standing-environment-" + action + "-missing-at-closure")
						exec(t, `INSERT INTO role_permissions (role_id,permission_id)
							SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p
							WHERE o.slug=$1 AND r.slug='standing-completion-machine' AND (p.resource,p.action)=('pipeline_triggers',$2)`, org, action)
						denied, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, atClosure)
						require.ErrorContains(t, err, "authority_revoked", "restoring environment permission must not create authority at closure")
						require.Equal(t, "refused", denied.State)
					}
					unreadable := closeRoot("standing-pipeline-read-lost")
					exec(t, `DELETE FROM role_permissions rp USING roles r,organizations o,permissions p
						WHERE rp.role_id=r.id AND r.organization_id=o.id AND rp.permission_id=p.id
						AND o.slug=$1 AND r.slug='standing-completion-machine' AND (p.resource,p.action)=('pipelines','read')`, org)
					denied, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, unreadable)
					require.ErrorContains(t, err, "authority_revoked")
					require.Equal(t, "refused", denied.State)
					unreadableAtClosure := closeRoot("standing-pipeline-unreadable-at-closure")
					exec(t, `INSERT INTO role_permissions (role_id,permission_id)
						SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p
						WHERE o.slug=$1 AND r.slug='standing-completion-machine' AND (p.resource,p.action)=('pipelines','read')`, org)
					denied, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, unreadableAtClosure)
					require.ErrorContains(t, err, "authority_revoked", "restoring read access must not create authority at closure")
					require.Equal(t, "refused", denied.State)
					_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, id)
					require.NoError(t, err, "the still-active client passes admission with read restored")
				}
				canceledID := closeRoot("standing-canceled-before-admission-" + fixture.name)
				require.NoError(t, dispatcher.Dispatch(ctx))
				var canceledRun slug.Slug
				var canceledJob int64
				require.NoError(t, pool.QueryRow(ctx, `
SELECT run.run_slug, run.worker_job_id FROM pipeline_completion_snapshots snapshot
JOIN pipeline_runs run ON (run.project_environment_id,run.run_slug)=(snapshot.project_environment_id,snapshot.child_run_slug)
WHERE snapshot.id=$1 AND run.status='queued'`, canceledID).Scan(&canceledRun, &canceledJob))
				exec(t, `UPDATE river_job SET state='cancelled', finalized_at=now(),
    metadata=metadata || jsonb_build_object('cancel_attempted_at', now()) WHERE id=$1`, canceledJob)
				require.NoError(t, dispatcher.Dispatch(ctx))
				require.NoError(t, pool.QueryRow(ctx, boundJob, env, canceledRun).Scan(&retainedJob))
				require.Equal(t, canceledJob, retainedJob, "repair must honor the cancellation")
				pruned, err := pool.Exec(ctx, "DELETE FROM river_job WHERE id=$1", canceledJob)
				require.NoError(t, err)
				require.Zero(t, pruned.RowsAffected(), "pruning must preserve unrecorded cancellation evidence")
				exec(t, `UPDATE pipeline_runs SET started_at=now()-interval '1 hour' WHERE worker_job_id=$1`, canceledJob)
				require.NoError(t, executor.ReconcileInterruptedRuns(ctx, time.Now()))
				require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM pipeline_runs WHERE worker_job_id=$1`, canceledJob).Scan(&runState))
				require.Equal(t, "canceled", runState)
				pruned, err = pool.Exec(ctx, "DELETE FROM river_job WHERE id=$1", canceledJob)
				require.NoError(t, err)
				require.EqualValues(t, 1, pruned.RowsAffected(), "pruning can resume after terminal closure")
				require.NoError(t, dispatcher.Dispatch(ctx))
				require.NoError(t, pool.QueryRow(ctx, "SELECT state FROM pipeline_completion_snapshots WHERE id=$1", canceledID).Scan(&state))
				require.Equal(t, "completed", state)

				fixture.revoke(t)
				_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, id)
				require.ErrorContains(t, err, "authority_revoked", "already queued work must recheck its origin")
				job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{
					ID: jobID, Queue: queue, Attempt: 1, AttemptedAt: &claimedAt,
				}, Args: args}
				var canceled *river.JobCancelError
				require.ErrorAs(t, worker.Work(ctx, job), &canceled)
				require.ErrorIs(t, canceled, authorization.ErrQueuedAuthorityLost)
				require.NoError(t, pool.QueryRow(ctx, `SELECT status FROM pipeline_runs WHERE worker_job_id=$1`, jobID).Scan(&runState))
				require.Equal(t, "canceled", runState)
				revoked := closeRoot("standing-revoked-" + fixture.name)
				denied, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, revoked)
				require.ErrorContains(t, err, "authority_revoked")
				require.Equal(t, "refused", denied.State)
			})
		}
	})
	t.Run("disabled trigger skips the editor role lock", func(t *testing.T) {
		editor, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = editor.Rollback(ctx) }()
		_, err = editor.Exec(ctx, `SELECT r.id FROM roles r JOIN organizations o ON o.id=r.organization_id
            WHERE o.slug=$1 AND r.slug='completion-owner' FOR UPDATE OF r`, org)
		require.NoError(t, err)
		closure, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = closure.Rollback(ctx) }()
		_, err = closure.Exec(ctx, `SET LOCAL lock_timeout='1s'`)
		require.NoError(t, err)
		_, err = closure.Exec(ctx, `UPDATE pipeline_triggers SET enabled=false, revision=revision+1 WHERE project_environment_id=$1 AND slug=$2`, env, trigger.Slug)
		require.NoError(t, err)
		_, err = closure.Exec(ctx, insertClosedRun, env, "disabled-with-role-edit")
		require.NoError(t, err)
		var reason string
		var skippedAuthority bool
		err = closure.QueryRow(ctx, `SELECT decision_reason, closure_authority IS NULL FROM pipeline_completion_snapshots
            WHERE project_environment_id=$1 AND root_run_slug='disabled-with-role-edit' AND trigger_slug=$2`, env, trigger.Slug).Scan(&reason, &skippedAuthority)
		require.NoError(t, err)
		require.Equal(t, "trigger_disabled", reason)
		require.True(t, skippedAuthority)
	})
	t.Run("scoped grants are checked at closure and admission", func(t *testing.T) {
		exec(`DELETE FROM role_permissions WHERE role_id=(SELECT r.id FROM roles r JOIN organizations o ON o.id=r.organization_id WHERE o.slug=$1 AND r.slug='completion-owner')`, org)
		defer exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p WHERE o.slug=$1 AND r.slug='completion-owner' AND p.resource='*' AND p.action='*'`, org)
		exec(`INSERT INTO roles(organization_id,slug,name) SELECT id,'scoped-completion','Scoped completion' FROM organizations WHERE slug=$1`, org)
		exec(`INSERT INTO permissions(resource,action) VALUES ('pipelines','read'),('pipelines','execute'),('pipeline_triggers','update') ON CONFLICT DO NOTHING`)
		exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p WHERE o.slug=$1 AND r.slug='scoped-completion' AND (p.resource,p.action) IN (('pipelines','read'),('pipelines','execute'),('pipeline_triggers','update'))`, org)
		exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
			SELECT r.organization_id,m.id,r.id,'environment','environments',pe.environment_id FROM roles r
			JOIN project_environments pe ON pe.organization_id=r.organization_id
			JOIN organization_members m ON m.organization_id=r.organization_id JOIN users u ON u.id=m.user_id
			WHERE r.slug='scoped-completion' AND pe.id=$1 AND u.slug=$2`, env, actorSlug)
		before := closeRoot("no-upstream-permission")
		exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
			SELECT r.organization_id,m.id,r.id,'resource','pipelines',ps.id FROM roles r
			JOIN project_environments pe ON pe.organization_id=r.organization_id
			JOIN pipeline_specs ps ON ps.project_id=pe.project_id AND ps.slug='upstream'
			JOIN organization_members m ON m.organization_id=r.organization_id JOIN users u ON u.id=m.user_id
			WHERE r.slug='scoped-completion' AND pe.id=$1 AND u.slug=$2`, env, actorSlug)
		_, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, before)
		require.ErrorContains(t, err, "authority_revoked")
		after := closeRoot("scoped-completion-permission")
		_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, after)
		require.NoError(t, err)
		exec(`DELETE FROM authorization_scoped_grants g USING roles r,organizations o
			WHERE g.role_id=r.id AND r.organization_id=o.id AND o.slug=$1 AND r.slug='scoped-completion' AND g.scope='environment'`, org)
		_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, after)
		require.ErrorContains(t, err, "authority_revoked")
		exec(`DELETE FROM roles r USING organizations o WHERE o.id=r.organization_id AND o.slug=$1 AND r.slug='scoped-completion'`, org)
	})
	t.Run("capacity preserves terminal obligations and recovers", func(t *testing.T) {
		for i := range 100 {
			closeRoot(fmt.Sprintf("capacity-%d", i))
		}
		var count int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_completion_capacity capacity JOIN organizations o ON o.id=capacity.organization_id WHERE o.slug=$1`, org).Scan(&count))
		require.Equal(t, 100, count)
		exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,ended_at)
            SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,'capacity-waiting',source_environment_slug,'succeeded',0,'fetch','{}','manual','capacity-waiting',NOW() FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template'`, env)
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_terminal_obligations WHERE project_environment_id=$1 AND attempt_run_slug='capacity-waiting' AND resolved_at IS NULL`, env).Scan(&count))
		require.Equal(t, 1, count, "capacity pressure cannot roll back a terminal run or resolve its obligation")
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_logical_closures WHERE project_environment_id=$1 AND root_run_slug='capacity-waiting'`, env).Scan(&count))
		require.Zero(t, count)
		exec(`UPDATE pipeline_completion_snapshots SET state='refused',decision_reason='test_release',completed_at=NOW() WHERE project_environment_id=$1 AND root_run_slug='capacity-0'`, env)
		exec(`UPDATE pipeline_run_terminal_obligations SET next_evaluation_at=NOW() WHERE project_environment_id=$1 AND root_run_slug='capacity-waiting'`, env)
		require.NoError(t, pipelinetriggers.NewRepository().ReconcileLogicalRunFinalizationsForSystem(ctx, pool))
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug='capacity-waiting' AND state='pending'`, env).Scan(&count))
		require.Equal(t, 1, count)
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_terminal_obligations WHERE project_environment_id=$1 AND attempt_run_slug='capacity-waiting' AND resolved_at IS NULL`, env).Scan(&count))
		require.Zero(t, count)
		exec(`UPDATE pipeline_completion_snapshots SET state='refused',decision_reason='test_release',completed_at=NOW() WHERE project_environment_id=$1 AND state='pending'`, env)
	})
	t.Run("renaming a pipeline preserves its pending dispatch identity", func(t *testing.T) {
		id := closeRoot("renamed-trigger-parent")
		exec(`UPDATE pipeline_specs SET name='Upstream renamed' WHERE project_id=(SELECT project_id FROM project_environments WHERE id=$1) AND slug='upstream'`, env)

		executor, producer := newCompletionTestExecutor(t, pool)
		dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, pipelinetriggers.NewRepository(), svc, executor, producer)
		require.NoError(t, err)
		require.NoError(t, dispatcher.Dispatch(ctx))
		require.NoError(t, dispatcher.Dispatch(ctx))

		accepted, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, id)
		require.NoError(t, err)
		require.Equal(t, trigger.Slug, accepted.TriggerSlug)
		require.EqualValues(t, 1, accepted.TriggerRevision)
		require.Equal(t, slug.Slug("renamed-trigger-parent"), accepted.RootRunSlug)
		require.Equal(t, slug.Slug("renamed-trigger-parent"), accepted.FinalAttemptRunSlug)
		require.Equal(t, slug.Slug(fmt.Sprintf("completion-%d", id)), accepted.ChildRunSlug)
		var snapshots, children int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*), count(child_run_slug) FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug='renamed-trigger-parent' AND trigger_slug='after-upstream'`, env).Scan(&snapshots, &children))
		require.Equal(t, 1, snapshots)
		require.Equal(t, 1, children)
	})
	t.Run("shared source without a completion trigger creates no child", func(t *testing.T) {
		exec(`INSERT INTO pipeline_specs(project_id,slug,name,spec_hash,spec_jsonb,source_path,source_ref,last_applied_commit)
            SELECT project_id,'shared-source','Shared source','shared-source-hash',
                jsonb_set(spec_jsonb,'{metadata,slug}','"shared-source"'),'pipelines/shared-source.json',source_ref,last_applied_commit
            FROM pipeline_specs WHERE project_id=(SELECT project_id FROM project_environments WHERE id=$1) AND slug='upstream'`, env)
		exec(`INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_hash)
            SELECT project_id,'shared-source','shared-source-hash' FROM project_environments WHERE id=$1`, env)
		exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,ended_at)
            SELECT pe.project_id,pe.id,pv.id,pv.spec_hash,'v1',ps.slug,'shared-source-root',$2,'succeeded',0,'fetch','{}','manual','shared-source-root',NOW()
			FROM project_environments pe JOIN pipeline_specs ps ON ps.project_id=pe.project_id AND ps.slug='shared-source' JOIN pipeline_versions pv ON pv.project_id=ps.project_id AND pv.pipeline_slug=ps.slug WHERE pe.id=$1`, env, environment)
		var closures, snapshots, children int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_logical_closures WHERE project_environment_id=$1 AND root_run_slug='shared-source-root'`, env).Scan(&closures))
		require.Equal(t, 1, closures)
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*), count(child_run_slug) FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug='shared-source-root'`, env).Scan(&snapshots, &children))
		require.Zero(t, snapshots)
		require.Zero(t, children)
	})
	t.Run("dispatch persistence", func(t *testing.T) {
		testCompletionDispatchPersistence(t, pool, org, project, environment, env, closeRoot("dispatch-parent"), svc)
	})
	t.Run("a retired child address refuses the completion once", func(t *testing.T) {
		id := closeRoot("retired-child-parent")
		child := fmt.Sprintf("completion-%d", id)
		exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,api_version,pipeline_slug,run_slug,
                source_environment_slug,status,duration_ms,step_slug,timeline)
            SELECT pe.project_id,pe.id,'v1','upstream',$2,$3,'queued',0,'','{}'
            FROM project_environments pe WHERE pe.id=$1`, env, child, environment)
		exec(`DELETE FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug=$2`, env, child)
		executor, producer := newCompletionTestExecutor(t, pool)
		dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, pipelinetriggers.NewRepository(), svc, executor, producer)
		require.NoError(t, err)
		require.NoError(t, dispatcher.Dispatch(ctx))
		require.NoError(t, dispatcher.Dispatch(ctx))
		var refused bool
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT state='refused' AND decision_reason='run_slug_reserved' AND child_run_slug IS NULL
			   AND NOT EXISTS (SELECT FROM pipeline_runs WHERE project_environment_id=$2 AND run_slug=$3)
			   AND NOT EXISTS (SELECT FROM river_job WHERE args->>'organization_slug'=$4 AND args->>'run_slug'=$3)
			FROM pipeline_completion_snapshots WHERE id=$1`, id, env, child, org).Scan(&refused))
		require.True(t, refused)
	})
	t.Run("runtime admission", func(t *testing.T) {
		testCompletionDispatcherAdmission(t, pool, org, project, environment, env, closeRoot("runtime-parent"), closeRoot("dispatch-failed"), closeRoot("revoked-before-execution"), closeRoot("retired-before-execution"), svc)
	})
	t.Run("worker process crashes", func(t *testing.T) {
		testCompletionWorkerCrashes(t, pool, org, project, environment, env, actor, svc)
	})
	t.Run("acceptance serializes trigger edits", func(t *testing.T) {
		id := closeRoot("acceptance-wins")
		executor, producer := newCompletionTestExecutor(t, pool)
		entered, release := make(chan struct{}), make(chan struct{})
		dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, pipelinetriggers.NewRepository(), svc, gatedCompletionAdmission{executor, entered, release}, producer)
		require.NoError(t, err)
		result := make(chan error, 1)
		go func() { result <- dispatcher.Dispatch(ctx) }()
		// Always release the transaction, including assertion failures.
		released := false
		defer func() {
			if !released {
				close(release)
			}
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("admission did not reach its transaction fence")
		}
		update := model.UpdatePipelineTrigger{Name: input.Name, Type: input.Type, Enabled: false, PipelineSlug: input.PipelineSlug, VersionPolicy: input.VersionPolicy, RetryPolicy: input.RetryPolicy, CompletionConfig: input.CompletionConfig}
		blocked, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		_, err = svc.UpdatePipelineTrigger(blocked, org, project, environment, trigger.Slug, update, actor)
		cancel()
		require.Error(t, err, "a trigger edit cannot pass an uncommitted acceptance")
		close(release)
		released = true
		require.NoError(t, <-result)
		_, err = svc.UpdatePipelineTrigger(ctx, org, project, environment, trigger.Slug, update, actor)
		require.NoError(t, err)
		accepted, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, id)
		require.NoError(t, err)
		require.Equal(t, "accepted", accepted.State, "an edit after acceptance cannot cancel the accepted child")
		update.Enabled = true
		_, err = svc.UpdatePipelineTrigger(ctx, org, project, environment, trigger.Slug, update, actor)
		require.NoError(t, err)
	})
	t.Run("overlapping roots finalizing in reverse order retain exact parents", func(t *testing.T) {
		branch := input
		branch.Slug = "second-branch"
		created, err := svc.CreatePipelineTrigger(ctx, org, project, environment, branch, actor)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, svc.DeletePipelineTrigger(context.WithoutCancel(ctx), org, project, environment, created.Slug, actor))
		})
		for _, root := range []string{"fanout-first", "fanout-second"} {
			exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug)
                SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,$2,source_environment_slug,'running',0,'fetch','{}','manual',$2 FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template'`, env, root)
		}
		// Close in reverse order, then suppress only the second branch before admission.
		for _, root := range []string{"fanout-second", "fanout-first"} {
			exec(`UPDATE pipeline_runs SET status='succeeded',ended_at=NOW() WHERE project_environment_id=$1 AND run_slug=$2`, env, root)
		}
		_, err = svc.UpdatePipelineTrigger(ctx, org, project, environment, created.Slug, model.UpdatePipelineTrigger{Name: branch.Name, Type: branch.Type, Enabled: false, PipelineSlug: branch.PipelineSlug, VersionPolicy: branch.VersionPolicy, RetryPolicy: branch.RetryPolicy, CompletionConfig: branch.CompletionConfig}, actor)
		require.NoError(t, err)
		executor, producer := newCompletionTestExecutor(t, pool)
		dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, pipelinetriggers.NewRepository(), svc, executor, producer)
		require.NoError(t, err)
		require.NoError(t, dispatcher.Dispatch(ctx))
		children := map[string]bool{}
		for _, root := range []string{"fanout-first", "fanout-second"} {
			var id int
			var closureRoot, child, final, state, reason string
			require.NoError(t, pool.QueryRow(ctx, `SELECT root_run_slug,final_attempt_run_slug FROM pipeline_run_logical_closures WHERE project_environment_id=$1 AND root_run_slug=$2`, env, root).Scan(&closureRoot, &final))
			require.Equal(t, root, closureRoot)
			require.Equal(t, root, final)
			require.NoError(t, pool.QueryRow(ctx, `SELECT id,child_run_slug,final_attempt_run_slug FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug=$2 AND trigger_slug='after-upstream' AND state='accepted'`, env, root).Scan(&id, &child, &final))
			require.Equal(t, root, final)
			require.False(t, children[child], "distinct roots cannot share an initial child")
			children[child] = true
			require.NoError(t, pool.QueryRow(ctx, `SELECT state,decision_reason,COALESCE(child_run_slug,'') FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug=$2 AND trigger_slug='second-branch'`, env, root).Scan(&state, &reason, &child))
			require.Equal(t, "refused", state)
			require.Equal(t, "trigger_disabled", reason)
			require.Empty(t, child)
			accepted, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, id)
			require.NoError(t, err)
			require.Equal(t, slug.Slug(root), accepted.RootRunSlug)
		}
	})
	t.Run("eight edge runtime guard", func(t *testing.T) {
		executor, producer := newCompletionTestExecutor(t, pool)
		dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, pipelinetriggers.NewRepository(), svc, executor, producer)
		require.NoError(t, err)
		upstream := slug.Slug("downstream")
		for depth := 2; depth <= 9; depth++ {
			target := slug.Slug(fmt.Sprintf("hop-%d", depth))
			exec(`INSERT INTO pipeline_specs(project_id,slug,name,spec_hash,spec_jsonb,source_path,source_ref,last_applied_commit) SELECT project_id,$2,$2,'hash-v2','{}','pipelines/hop.json','refs/heads/main',repeat('0',40) FROM project_environments WHERE id=$1`, env, target)
			exec(`INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_hash) SELECT project_id,$2,'hash-v2' FROM project_environments WHERE id=$1`, env, target)
			exec(`INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization) SELECT project_id,$2,'compiled-v2','hash-v2',1,'compiled'::bytea FROM project_environments WHERE id=$1`, env, target)
			exec(`INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization) SELECT project_id,id,$2,'compiled-v2','resolution-v2','materialized-v2'::bytea FROM project_environments WHERE id=$1`, env, target)
			exec(`INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,current_version_id,current_resolution_digest,deployed_by_actor_type) SELECT pe.project_id,pe.id,$2,v.id,'resolution-v2','user' FROM project_environments pe JOIN pipeline_versions v ON v.project_id=pe.project_id AND v.pipeline_slug=$2 WHERE pe.id=$1`, env, target)
			chain := input
			chain.Slug, chain.PipelineSlug = target, target
			chain.CompletionConfig = &model.PipelineTriggerCompletionConfig{UpstreamPipelineSlug: upstream, Condition: model.PipelineCompletionConditionSuccess, ExecutionGrantEnabled: true}
			created, err := svc.CreatePipelineTrigger(ctx, org, project, environment, chain, actor)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, svc.DeletePipelineTrigger(context.WithoutCancel(ctx), org, project, environment, created.Slug, actor))
			})
			upstream = target
		}
		id := closeRoot("depth-root")
		root := "depth-root"
		for depth := 1; depth <= 9; depth++ {
			var state, reason, child string
			var actualDepth int
			require.NoError(t, pool.QueryRow(ctx, `SELECT id,state,COALESCE(decision_reason,''),causal_depth FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug=$2`, env, root).Scan(&id, &state, &reason, &actualDepth))
			require.Equal(t, depth, actualDepth)
			if depth == 9 {
				require.Equal(t, "refused", state)
				require.Equal(t, "causal_depth_exceeded", reason)
				break
			}
			require.NoError(t, dispatcher.Dispatch(ctx))
			require.NoError(t, pool.QueryRow(ctx, `SELECT child_run_slug FROM pipeline_completion_snapshots WHERE id=$1 AND state='accepted'`, id).Scan(&child))
			// SQL fixture materializations test admission and closure, not provider execution.
			exec(`UPDATE pipeline_runs SET status='succeeded',ended_at=NOW() WHERE project_environment_id=$1 AND run_slug=$2`, env, child)
			root = child
		}
	})
	t.Run("completion grants bind editor identities across replacement", func(t *testing.T) {
		update := model.UpdatePipelineTrigger{Name: input.Name, Type: input.Type, Enabled: input.Enabled, PipelineSlug: input.PipelineSlug, VersionPolicy: input.VersionPolicy, RetryPolicy: input.RetryPolicy, CompletionConfig: input.CompletionConfig}
		edit := func(editor model.EventActor) {
			t.Helper()
			_, err := svc.UpdatePipelineTrigger(ctx, org, project, environment, trigger.Slug, update, editor)
			require.NoError(t, err)
		}
		check := func(root string, allowed bool) {
			t.Helper()
			_, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, closeRoot(root))
			if allowed {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "authority_revoked")
			}
		}
		exec(`DELETE FROM organization_members m USING organizations o,users u WHERE m.organization_id=o.id AND m.user_id=u.id AND o.slug=$1 AND u.slug=$2`, org, actorSlug)
		exec(`INSERT INTO organization_members(organization_id,user_id,role_id) SELECT r.organization_id,u.id,r.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN users u WHERE o.slug=$1 AND r.slug='completion-owner' AND u.slug=$2`, org, actorSlug)
		check("replaced-member", false)
		edit(actor)
		check("reauthorized-member", true)

		key := slug.Slug("completion-key")
		addKey := func(hash string) error {
			_, err := pool.Exec(ctx, `INSERT INTO api_keys(organization_id,slug,name,token_hash,token_prefix,role_id) SELECT r.organization_id,$2,'Completion key',$3,'test',r.id FROM roles r JOIN organizations o ON o.id=r.organization_id WHERE o.slug=$1 AND r.slug='completion-owner'`, org, key, hash)
			return err
		}
		require.NoError(t, addKey("synthetic-a-"+suffix))
		edit(model.APIKeyEventActor(key))
		check("original-key", true)
		exec(`DELETE FROM api_keys k USING organizations o WHERE k.organization_id=o.id AND o.slug=$1 AND k.slug=$2`, org, key)
		require.True(t, postgres.IsUniqueViolation(addKey("synthetic-b-"+suffix), "uq_api_keys_org_slug"))
		key = "fresh-completion-key"
		require.NoError(t, addKey("synthetic-b-"+suffix))
		check("replaced-key", false)
		edit(model.APIKeyEventActor(key))
		check("reauthorized-key", true)

		// Migrated trigger revisions have no historical editor ID to authenticate.
		exec(`UPDATE pipeline_triggers SET completion_editor_id=NULL, revision=revision+1 WHERE project_environment_id=$1 AND slug=$2`, env, trigger.Slug)
		check("legacy-unbound-trigger", false)
		edit(actor)
		check("reauthorized-legacy-trigger", true)
	})
	selected := closeRoot("select-v2")
	waiting := closeRoot("waiting")
	accepted := closeRoot("accepted-root")
	exec(`UPDATE pipeline_completion_snapshots SET state='accepted',child_run_slug='accepted-child' WHERE id=$1`, accepted)
	exec(`INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_hash) SELECT project_id,'downstream','hash-v3' FROM project_environments WHERE id=$1`, env)
	exec(`INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization) SELECT project_id,'downstream','compiled-v3','hash-v3',1,'compiled-v3'::bytea FROM project_environments WHERE id=$1`, env)
	exec(`INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization) SELECT project_id,id,'downstream','compiled-v3','resolution-v3','materialized-v3'::bytea FROM project_environments WHERE id=$1`, env)
	exec(`UPDATE pipeline_deployments SET current_version_id=(SELECT id FROM pipeline_versions WHERE project_id=pipeline_deployments.project_id AND pipeline_slug='downstream' AND spec_hash='hash-v3'),current_resolution_digest='resolution-v3',revision=revision+1 WHERE project_environment_id=$1 AND pipeline_slug='downstream'`, env)
	snapshot, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, selected)
	require.NoError(t, err)
	require.Equal(t, "hash-v2", snapshot.VersionHash)
	require.Equal(t, "resolution-v2", snapshot.ResolutionDigest)
	require.JSONEq(t, completionFixtureMaterialization, string(snapshot.Materialization))
	require.EqualValues(t, 1, snapshot.DeploymentRevision)
	inspected, err := pipelineruns.New().ListCompletionDecisions(ctx, pool, org, project, environment, "select-v2")
	require.NoError(t, err)
	require.Len(t, inspected, 1)
	require.Equal(t, "hash-v2", *inspected[0].SelectedVersionHash)
	require.Equal(t, "resolution-v2", *inspected[0].SelectedResolutionDigest)
	require.Equal(t, int64(1), *inspected[0].SelectedDeploymentRevision)

	exec(`UPDATE pipeline_completion_snapshots SET state='completed',completed_at=NOW() WHERE id=$1`, selected)
	_, err = svc.CheckCompletionSnapshot(ctx, "other-organization", project, environment, selected)
	require.Error(t, err)
	_, err = svc.CheckCompletionSnapshot(ctx, org, "other-project", environment, selected)
	require.Error(t, err)
	_, err = svc.CheckCompletionSnapshot(ctx, org, project, "other-environment", selected)
	require.Error(t, err)
	owner, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = pipelinetriggers.NewRepository().LoadCompletionSnapshot(ctx, owner, org, project, environment, accepted)
	require.NoError(t, err)
	revoker, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = revoker.Exec(ctx, `SET LOCAL lock_timeout='100ms'`)
	require.NoError(t, err)
	_, err = revoker.Exec(ctx, `DELETE FROM role_permissions WHERE role_id=(SELECT r.id FROM roles r JOIN organizations o ON o.id=r.organization_id WHERE o.slug=$1 AND r.slug='completion-owner')`, org)
	require.ErrorContains(t, err, "lock timeout", "permission revocation must serialize with admission/execution authority")
	require.NoError(t, revoker.Rollback(ctx))
	require.NoError(t, owner.Rollback(ctx))
	exec(`DELETE FROM pipeline_deployments WHERE project_environment_id=$1 AND pipeline_slug='downstream'`, env)
	missingDeployment := closeRoot("missing-deployment")
	exec(`INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,current_version_id,current_resolution_digest,deployed_by_actor_type) SELECT pe.project_id,pe.id,'downstream',v.id,'resolution-v3','user' FROM project_environments pe JOIN pipeline_versions v ON v.project_id=pe.project_id AND v.pipeline_slug='downstream' AND v.spec_hash='hash-v3' WHERE pe.id=$1`, env)
	refused, err := svc.CheckCompletionSnapshot(ctx, org, project, environment, missingDeployment)
	require.ErrorContains(t, err, "deployment_missing")
	require.Equal(t, "refused", refused.State, "a later deployment cannot revive a closure refusal")
	missingEvidence, err := pipelineruns.New().ListCompletionDecisions(ctx, pool, org, project, environment, "missing-deployment")
	require.NoError(t, err)
	require.Len(t, missingEvidence, 1)
	require.Equal(t, "deployment_missing", *missingEvidence[0].DecisionReason)
	require.Nil(t, missingEvidence[0].ChildRunSlug)
	require.Nil(t, missingEvidence[0].SelectedVersionHash)
	require.Nil(t, missingEvidence[0].SelectedDeploymentRevision)

	exec(`UPDATE environments SET protected=true WHERE id=(SELECT environment_id FROM project_environments WHERE id=$1)`, env)
	protectedRoot := closeRoot("protected-target")
	exec(`UPDATE environments SET protected=false WHERE id=(SELECT environment_id FROM project_environments WHERE id=$1)`, env)
	_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, protectedRoot)
	require.ErrorContains(t, err, "protected_environment")
	// Permission restoration must never supply authority missing at closure.
	exec(`DELETE FROM role_permissions WHERE role_id=(SELECT r.id FROM roles r JOIN organizations o ON o.id=r.organization_id WHERE o.slug=$1 AND r.slug='completion-owner')`, org)
	noAuthority := closeRoot("no-authority")
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p WHERE o.slug=$1 AND r.slug='completion-owner' AND p.resource='*' AND p.action='*'`, org)
	_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, noAuthority)
	require.ErrorContains(t, err, "authority_revoked")
	currentAuthority := closeRoot("current-authority")
	exec(`UPDATE users SET deleted_at=NOW() WHERE slug=$1`, actorSlug)
	deletedActor := closeRoot("deleted-actor")
	_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, currentAuthority)
	require.ErrorContains(t, err, "authority_revoked", "soft deletion revokes current execution authority")
	exec(`UPDATE users SET deleted_at=NULL WHERE slug=$1`, actorSlug)
	_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, deletedActor)
	require.ErrorContains(t, err, "authority_revoked", "restoration cannot replace authority missing at closure")
	update := model.UpdatePipelineTrigger{Name: input.Name, Type: input.Type, Enabled: input.Enabled, PipelineSlug: input.PipelineSlug, VersionPolicy: input.VersionPolicy, RetryPolicy: input.RetryPolicy, CompletionConfig: input.CompletionConfig}
	update.CompletionConfig.ExecutionGrantEnabled = false
	_, err = svc.UpdatePipelineTrigger(ctx, org, project, environment, trigger.Slug, update, actor)
	require.NoError(t, err)
	var state, reason string
	require.NoError(t, pool.QueryRow(ctx, `SELECT state,decision_reason FROM pipeline_completion_snapshots WHERE id=$1`, waiting).Scan(&state, &reason))
	require.Equal(t, "refused", state)
	require.Equal(t, "grant_revoked", reason)
	_, err = svc.CheckCompletionSnapshot(ctx, org, project, environment, accepted)
	require.ErrorContains(t, err, "selected_deployment_missing", "the original deployment was deleted; trigger edits alone cannot revoke an accepted child")
	require.NoError(t, pool.QueryRow(ctx, `SELECT state FROM pipeline_completion_snapshots WHERE id=$1`, accepted).Scan(&state))
	require.Equal(t, "accepted", state, "revocation cannot cancel an accepted child")
	_, err = pool.Exec(ctx, `UPDATE pipeline_completion_trigger_revisions SET configuration='{}' WHERE project_environment_id=$1`, env)
	require.ErrorContains(t, err, "immutable")
	_, err = pool.Exec(ctx, `UPDATE pipeline_completion_snapshots SET selected_version_hash='replacement' WHERE id=$1`, selected)
	require.ErrorContains(t, err, "immutable")
	require.NoError(t, retention.New().PruneCompletionDetailsBefore(ctx, pool, org, time.Now().Add(time.Hour)))
	var detailed, tombstones int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_completion_snapshots WHERE id=$1`, selected).Scan(&detailed))
	require.Zero(t, detailed)
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_completion_tombstones tombstone JOIN pipeline_run_logical_closures closure ON closure.id=tombstone.closure_id WHERE closure.project_environment_id=$1 AND closure.root_run_slug='select-v2'`, env).Scan(&tombstones))
	require.Equal(t, 1, tombstones)
	exec(`INSERT INTO pipeline_completion_snapshots(organization_id,project_environment_id,closure_id,trigger_id,trigger_revision,trigger_slug,root_run_slug,final_attempt_run_slug,downstream_pipeline_slug,causal_depth,state)
        SELECT tombstone.organization_id,closure.project_environment_id,closure.id,tombstone.trigger_id,tombstone.trigger_revision,'after-upstream','select-v2',closure.final_attempt_run_slug,'downstream',1,'pending'
        FROM pipeline_completion_tombstones tombstone JOIN pipeline_run_logical_closures closure ON closure.id=tombstone.closure_id WHERE closure.project_environment_id=$1 AND closure.root_run_slug='select-v2'`, env)
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND root_run_slug='select-v2'`, env).Scan(&detailed))
	require.Zero(t, detailed, "redelivery cannot recreate detail or pending work after retention")
	var detail []byte
	require.NoError(t, pool.QueryRow(ctx, `SELECT trigger_configuration FROM pipeline_completion_snapshots WHERE id=$1`, accepted).Scan(&detail))
	require.NotEmpty(t, detail, "unresolved accepted work survives retention")
	_, err = retention.New().DeletePipelineRunsBefore(ctx, pool, org, time.Now().Add(time.Hour))
	require.NoError(t, err)
	var retained int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='accepted-root'`, env).Scan(&retained))
	require.Equal(t, 1, retained)
	require.NoError(t, svc.DeletePipelineTrigger(ctx, org, project, environment, trigger.Slug, actor))
	input.Enabled = false
	input.CompletionConfig.ExecutionGrantEnabled = true
	_, err = svc.CreatePipelineTrigger(ctx, org, project, environment, input, actor)
	require.ErrorIs(t, err, pipelinetriggersvc.ErrPipelineTriggerSlugTaken)
	input.Slug = ""
	replacement, err := svc.CreatePipelineTrigger(ctx, org, project, environment, input, actor)
	require.NoError(t, err)
	require.Regexp(t, "^after-upstream-[a-z0-9]{6}$", replacement.Slug)
	require.NoError(t, pool.QueryRow(ctx, `SELECT trigger_configuration FROM pipeline_completion_snapshots WHERE id=$1`, accepted).Scan(&detail))
	require.NotContains(t, string(detail), replacement.Slug.String())
}

func TestCompletionClosureDoesNotDeadlockConcurrentRunInserts(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL")
	}
	pool := openIntegrationPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	org := slug.Slug("closure-lock-" + uuid.NewString())
	env := seedCompletionSource(t, pool, org, defaultProjectSlug, "local", "upstream")
	start := make(chan struct{})
	results := make(chan error, 2)
	// Run inserts hold foreign-key key-share locks before closing their roots.
	for i := 0; i < 2; i++ {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
		_, err = tx.Exec(ctx, `SET LOCAL lock_timeout='5s'`)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, `SELECT id FROM project_environments WHERE id=$1 FOR KEY SHARE`, env)
		require.NoError(t, err)
		go func(root string) {
			<-start
			_, err := tx.Exec(ctx, `INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,ended_at)
                SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,$2,source_environment_slug,'succeeded',0,'fetch','{}','manual',$2,NOW() FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template'`, env, root)
			if err == nil {
				err = tx.Commit(ctx)
			}
			results <- err
		}(fmt.Sprintf("concurrent-root-%d", i))
	}
	close(start)
	first, second := <-results, <-results
	require.NoError(t, first)
	require.NoError(t, second)
}

func TestCompletionConcurrentTopologyEditsRejectDisabledCycle(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL")
	}
	pool := openIntegrationPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	org := slug.Slug("graph-" + uuid.NewString())
	env := seedCompletionSource(t, pool, org, defaultProjectSlug, "local", "a")
	_, err := pool.Exec(ctx, `INSERT INTO pipeline_specs(project_id,slug,name,spec_hash,spec_jsonb,source_path,source_ref,last_applied_commit) SELECT project_id,'b','B','hash-b','{}'::jsonb,'pipelines/b.json','refs/heads/main',repeat('0',40) FROM project_environments WHERE id=$1`, env)
	require.NoError(t, err)
	svc := pipelinetriggersvc.New(true, postgres.NewTransactionManager(pool), pipelinetriggers.NewRepository(), completionPersistenceValidator{}, eventtest.NewProducer(nil), nil)
	start := make(chan struct{})
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func(i int) {
			<-start
			from, to := slug.Slug("a"), slug.Slug("b")
			if i == 1 {
				from, to = to, from
			}
			_, err := svc.CreatePipelineTrigger(ctx, org, defaultProjectSlug, "local", model.NewPipelineTrigger{
				Name: fmt.Sprintf("Edge %d", i), Slug: slug.Slug(fmt.Sprintf("edge-%d", i)), Type: model.PipelineTriggerTypeCompletion, PipelineSlug: to,
				VersionPolicy: model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed}, RetryPolicy: model.PipelineTriggerRetryPolicy{MaxAttempts: 1, BackoffStrategy: model.PipelineTriggerBackoffStrategyNone},
				CompletionConfig: &model.PipelineTriggerCompletionConfig{UpstreamPipelineSlug: from, Condition: model.PipelineCompletionConditionSuccess},
			}, model.SystemEventActor())
			results <- err
		}(i)
	}
	close(start)
	first, second := <-results, <-results
	require.NotEqual(t, first == nil, second == nil, "exactly one concurrent edge must commit")
	if first != nil {
		require.ErrorContains(t, first, "cycle")
	}
	if second != nil {
		require.ErrorContains(t, second, "cycle")
	}
}

func seedCompletionSource(t *testing.T, pool *pgxpool.Pool, org, project, environment, pipeline slug.Slug) int64 {
	t.Helper()
	ctx := t.Context()
	seedPipelineDeploymentOrg(t, pool, org)
	seedPipelineDeploymentEnvironment(t, pool, org, project, environment)
	txm := postgres.NewTransactionManager(pool)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	materializePipelines(t, ctx, store, org, project, pipelineDeploymentIntegrationPipeline(pipeline, "Completion source"))
	var env int64
	err = pool.QueryRow(ctx, `SELECT pe.id FROM project_environments pe JOIN projects p ON p.id=pe.project_id JOIN organizations o ON o.id=p.organization_id JOIN environments e ON e.id=pe.environment_id WHERE o.slug=$1 AND p.slug=$2 AND e.slug=$3`, org, project, environment).Scan(&env)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,ended_at)
        SELECT pe.project_id,pe.id,pv.id,pv.spec_hash,'v1',pv.pipeline_slug,'template',$2,'succeeded',0,'fetch','{}',NOW()
        FROM project_environments pe JOIN pipeline_specs ps ON ps.project_id=pe.project_id AND ps.slug=$3 JOIN pipeline_versions pv ON pv.id=ps.current_version_id WHERE pe.id=$1`, env, environment, pipeline)
	require.NoError(t, err)
	return env
}
