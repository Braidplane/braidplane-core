package ftpartifact

import (
	"context"
	"encoding/json"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func testStandingArtifactRead(t *testing.T, ctx context.Context, pool *pgxpool.Pool, api *executionbroker.Broker,
	org slug.Slug, environment int64, editor string, req executionbroker.FTPArtifactRequest, proxy *ftpRenameProxy, machine bool,
) {
	t.Helper()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	const issuer, audience = "https://issuer.example.test", "https://resource.example.test"
	const operation = "updatePipelineTrigger"
	// Reuse the exact artifact receipt and deployment from the native test.
	exec(`INSERT INTO role_permissions(role_id,permission_id)
	    SELECT r.id,perm.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions perm
	    WHERE o.slug=$1 AND r.slug='handoff-editor' AND perm.resource='queries' AND perm.action='execute'`, org)

	actorType := "user"
	var userGrant *int64
	var machineClient *string
	var revoke string
	var revokeKey any
	var principal string
	scope := authorization.StandingArtifactTriggerScopeKey(authorization.SourceDelegatedUser, operation)
	if machine {
		actorType, editor = "api_key", "artifact-machine"
		scope = authorization.StandingArtifactTriggerScopeKey(authorization.SourceDelegatedMachine, operation)
		require.NoError(t, pool.QueryRow(ctx, `WITH token AS (
		    INSERT INTO api_keys(organization_id,name,slug,token_hash,token_prefix,role_id)
		    SELECT o.id,'Artifact machine',$2::text,$2::text,'fixture',r.id
		    FROM organizations o JOIN roles r ON r.organization_id=o.id
		    WHERE o.slug=$1 AND r.slug='handoff-editor' RETURNING id,token_hash
		)
		INSERT INTO mcp_oauth_machine_clients(issuer,audience,client_id,client_secret_hash,api_key_id,api_key_token_hash,operation_scope_keys,expires_at)
		SELECT $3,$4,$2::text,repeat('b',64),id,token_hash,ARRAY[$5::text],now()+interval '1 hour' FROM token
		RETURNING 'api_key:'||api_key_id`, org, editor, issuer, audience, scope).Scan(&principal))
		machineClient = &editor
		revoke = "UPDATE mcp_oauth_machine_clients SET revoked_at=now() WHERE client_id=$1"
		revokeKey = editor
	} else {
		var grantID int64
		require.NoError(t, pool.QueryRow(ctx, `INSERT INTO mcp_oauth_grants
		    (issuer,audience,client_id,member_id,authentication_version,operation_scope_keys,expires_at)
		    SELECT $3,$4,'artifact-fixture',m.id,u.authentication_version,ARRAY[$5::text],now()+interval '1 hour'
		    FROM organization_members m JOIN users u ON u.id=m.user_id JOIN organizations o ON o.id=m.organization_id
		    WHERE o.slug=$1 AND u.slug=$2
		    RETURNING grant_id,'member:'||member_id`, org, editor, issuer, audience, scope).Scan(&grantID, &principal))
		userGrant = &grantID
		revoke = "UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1"
		revokeKey = grantID
	}
	require.NotEmpty(t, scope)
	exec(`UPDATE pipeline_triggers SET revision=revision+1,updated_by_actor_type=$2,updated_by_actor_slug=$3
	    WHERE project_environment_id=$1 AND slug='handoff'`, environment, actorType, editor)
	exec(`INSERT INTO pipeline_trigger_delegations(
	    pipeline_trigger_id,trigger_revision,operation,operation_scope_key,issuer,audience,user_grant_id,machine_client_id,principal_id)
	    SELECT id,revision,$2,$3,$4,$5,$6,$7,$8
	    FROM pipeline_triggers WHERE project_environment_id=$1 AND slug='handoff'`, environment,
		operation, scope, issuer, audience, userGrant, machineClient, principal)

	req.ConsumerAttempt = "standing-fixture-consumer"
	var standingSnapshotID int
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_completion_snapshots(
	    organization_id,project_environment_id,closure_id,trigger_id,trigger_revision,trigger_slug,root_run_slug,
	    final_attempt_run_slug,downstream_pipeline_slug,selected_version_id,selected_version_hash,selected_deployment_revision,
	    selected_resolution_digest,selected_materialization,trigger_configuration,closure_authority,causal_depth,state,
	    child_run_slug,selected_deployment_id,ancestor_pipeline_slugs,artifact_delivery_id)
	    SELECT s.organization_id,s.project_environment_id,s.closure_id,tr.id,tr.revision,tr.slug,s.root_run_slug,
	        s.final_attempt_run_slug,s.downstream_pipeline_slug,s.selected_version_id,s.selected_version_hash,s.selected_deployment_revision,
	        s.selected_resolution_digest,s.selected_materialization,
	        to_jsonb(tr)||jsonb_build_object('standing_delegated',true,'standing_upstream_pipeline_id',upstream.id),
	        capture_standing_completion_authority(s.organization_id,s.project_environment_id,tr.id,tr.revision,'orders','consumer'),
	        s.causal_depth,'accepted',$2,s.selected_deployment_id,s.ancestor_pipeline_slugs,s.artifact_delivery_id
	    FROM pipeline_completion_snapshots s JOIN pipeline_triggers tr ON tr.id=s.trigger_id
	    JOIN pipeline_specs upstream ON upstream.project_id=tr.project_id AND upstream.slug='orders'
	    WHERE s.id=$1 RETURNING id`, req.CompletionSnapshotID, req.ConsumerAttempt).Scan(&standingSnapshotID))
	req.CompletionSnapshotID = standingSnapshotID
	directory := strings.TrimPrefix(path.Dir(req.FinalPath), "/")
	exec(`INSERT INTO braidplane_admin.ftp_artifact_qualifications
	    (project_environment_id,data_source_id,binding_revision,config_digest,credential_reference,directory)
	    SELECT snapshot.project_environment_id,receipt.data_source_id,target->>'binding_revision',
	        receipt.source_config_digest,$2,$3
	    FROM pipeline_completion_snapshots snapshot JOIN pipeline_artifact_deliveries receipt ON receipt.id=snapshot.artifact_delivery_id
	    CROSS JOIN LATERAL jsonb_array_elements(convert_from(snapshot.selected_materialization,'UTF8')::jsonb->'targets') target
	    WHERE snapshot.id=$1 AND target->>'role'='query' AND target->>'step'='verify-file'`,
		req.CompletionSnapshotID, req.CredentialReference, directory)
	rawArgs, err := json.Marshal(jobs.PipelineRunExecutionArgs{
		OrganizationSlug: org, ProjectSlug: "orders", EnvironmentSlug: "test", PipelineSlug: "consumer",
		RunSlug: req.ConsumerAttempt, StandingCompletion: true, CompletionSnapshotID: req.CompletionSnapshotID,
	})
	require.NoError(t, err)
	exec("UPDATE pipeline_completion_snapshots SET execution_args=$2::jsonb WHERE id=$1", req.CompletionSnapshotID, rawArgs)
	claimedAt := time.Now().UTC().Truncate(time.Microsecond)
	var jobID int64
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO river_job(kind,queue,args,state,max_attempts,attempt,attempted_at)
	    VALUES('pipeline_run_execution',$1,$2,'running',1,1,$3) RETURNING id`,
		jobs.StandingCompletionRunQueue, rawArgs, claimedAt).Scan(&jobID))
	exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
	    pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,
	    deployment_id,deployment_revision,deployment_resolution_digest,worker_job_id,source_actor_type,source_actor_slug)
	    SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,
	        $2::text,source_environment_slug,'running',0,step_slug,'{}','completion',$2::text, deployment_id,deployment_revision,
	        deployment_resolution_digest,$3,$4,$5
	    FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='fixture-consumer'`,
		environment, req.ConsumerAttempt, jobID, actorType, editor)
	var config []byte
	queued := queriessvc.QueuedConnectorSource{
		JobID: jobID, StandingSchedule: true,
		CompletionClaim: &authorization.StandingCompletionClaim{Attempt: 1, AttemptedAt: claimedAt},
	}
	require.NoError(t, pool.QueryRow(ctx, `SELECT ds.config,ds.connection_test_revision,encode(sha256(convert_to(ds.config::text,'UTF8')),'hex')
	    FROM data_sources ds JOIN queries q ON q.data_source_id=ds.id WHERE q.id=$1`, req.ReadQueryID).
		Scan(&config, &queued.ConnectionRevision, &queued.SavedConfigDigest))
	req.ConfigJSON, req.QueuedSource = config, &queued
	claim := dbgen.HasOwnedStandingCompletionRunParams{
		JobID: jobID, SnapshotID: int64(req.CompletionSnapshotID), ExecutionArgs: rawArgs,
		Attempt: 1, AttemptedAt: postgres.ToTimestamptz(claimedAt),
	}
	work := authorization.WithStandingCompletionPublication(ctx, jobID, func(ctx context.Context, tx postgres.DBTX) error {
		owned, err := dbgen.New(tx).HasOwnedStandingCompletionRun(ctx, claim)
		if err != nil {
			return err
		}
		if !owned {
			return authorization.ErrQueuedAuthorityLost
		}
		return nil
	})
	work = authorization.WithStandingCompletionClaim(work, *queued.CompletionClaim)
	rows, err := api.ReadFTPArtifact(work, req)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"id": "102"}}, rows.Rows)

	retrievals := proxy.retrievals.Load()
	native := req
	native.QueuedSource = nil
	_, err = api.ReadFTPArtifact(ctx, native)
	require.ErrorIs(t, err, executionbroker.ErrFTPArtifactBindingRefused)
	_, err = api.ReadFTPArtifact(ctx, req)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
	require.Equal(t, retrievals, proxy.retrievals.Load())

	stopBeforeTransfer := func(sql string, args ...any) {
		t.Helper()
		applied := make(chan error, 1)
		stop := func() {
			_, err := pool.Exec(ctx, sql, args...)
			applied <- err
		}
		proxy.beforePassive.Store(&stop)
		t.Cleanup(func() { proxy.beforePassive.Store(nil) })
		_, err := api.ReadFTPArtifact(work, req)
		require.ErrorIs(t, err, executionbroker.ErrFTPArtifactBindingRefused)
		select {
		case err := <-applied:
			require.NoError(t, err)
		default:
			t.Fatal("FTP never requested a passive connection")
		}
		require.Equal(t, retrievals, proxy.retrievals.Load())
	}
	const qualify = "UPDATE braidplane_admin.ftp_artifact_qualifications SET directory=$2 WHERE project_environment_id=$1"
	stopBeforeTransfer(qualify, environment, "superseded-directory")
	exec(qualify, environment, directory)
	stopBeforeTransfer("UPDATE river_job SET attempted_at=attempted_at+interval '1 second' WHERE id=$1", jobID)
	exec("UPDATE river_job SET attempted_at=$2 WHERE id=$1", jobID, claimedAt)
	stopBeforeTransfer(revoke, revokeKey)
	_, err = api.ReadFTPArtifact(ctx, native)
	require.ErrorIs(t, err, executionbroker.ErrFTPArtifactBindingRefused)
	require.Equal(t, retrievals, proxy.retrievals.Load())
}
