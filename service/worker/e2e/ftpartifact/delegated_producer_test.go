package ftpartifact

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func testDelegatedArtifactPublication(t *testing.T, ctx context.Context, pool *pgxpool.Pool, api *executionbroker.Broker,
	org slug.Slug, environment, version, queryID int64, prototype executionbroker.FTPArtifactRequest,
	proxy *ftpRenameProxy, seedIntent func(executionbroker.FTPArtifactRequest, string, int64), machine bool,
) {
	t.Helper()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	const issuer, audience = "https://issuer.example.test", "https://resource.example.test"
	const manualOperation = "executePipeline"
	editor := slug.Slug(org.String() + "-editor")
	source := authorization.SourceDelegatedUser
	actor := model.EventActor{Type: model.EventActorTypeUser, Slug: &editor}
	if machine {
		source = authorization.SourceDelegatedMachine
		editor = "artifact-machine"
		actor.Type = model.EventActorTypeAPIKey
	}
	runScope := authorization.DelegationScopeKey(source, manualOperation)
	producerScope := authorization.DelegationScopeKey(source, authorization.OperationPublishPipelineFTPArtifact)
	require.NotEmpty(t, producerScope)
	require.NotEqual(t, runScope, producerScope)

	var grant int64
	var principal string
	if machine {
		require.NoError(t, pool.QueryRow(ctx, `WITH client AS (
			INSERT INTO mcp_oauth_machine_clients(issuer,audience,client_id,client_secret_hash,api_key_id,api_key_token_hash,operation_scope_keys,expires_at)
			SELECT $4,$5,'artifact-producer-machine',repeat('f',64),k.id,k.token_hash,ARRAY[$2::text,$3::text],now()+interval '1 hour'
			FROM api_keys k JOIN organizations o ON o.id=k.organization_id WHERE o.slug=$1 AND k.slug='artifact-machine'
			RETURNING issuer,audience,client_id,api_key_id
		), grant_row AS (
			INSERT INTO mcp_oauth_grants(issuer,audience,client_id,machine_client_id,operation_scope_keys,expires_at)
			SELECT issuer,audience,client_id,client_id,ARRAY[$2::text,$3::text],now()+interval '1 hour' FROM client RETURNING grant_id
		) SELECT grant_id,'api_key:'||api_key_id FROM grant_row CROSS JOIN client`,
			org, runScope, producerScope, issuer, audience).Scan(&grant, &principal))
	} else {
		require.NoError(t, pool.QueryRow(ctx, `INSERT INTO mcp_oauth_grants
		    (issuer,audience,client_id,member_id,authentication_version,operation_scope_keys,expires_at)
		    SELECT $3,$4,'artifact-producer-fixture',m.id,u.authentication_version,ARRAY[$5::text,$6::text],now()+interval '1 hour'
		    FROM organization_members m JOIN users u ON u.id=m.user_id JOIN organizations o ON o.id=m.organization_id
		    WHERE o.slug=$1 AND u.slug=$2 RETURNING grant_id,'member:'||member_id`,
			org, editor, issuer, audience, runScope, producerScope).Scan(&grant, &principal))
	}
	credentialHash := strings.Repeat("c", 64)
	if machine {
		credentialHash = strings.Repeat("d", 64)
	}
	exec(`INSERT INTO mcp_oauth_credentials(credential_hash,grant_id,kind,redirect_uri,challenge,expires_at)
	    VALUES($1,$2,'access','','',now()+interval '1 hour')`, credentialHash, grant)
	exec(`INSERT INTO permissions(resource,action) VALUES('datasources','read') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r
	    JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p
	    WHERE o.slug=$1 AND r.slug='handoff-editor' AND (p.resource,p.action)=('datasources','read') ON CONFLICT DO NOTHING`, org)

	var deployment int64
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_deployments
	    (project_id,project_environment_id,pipeline_slug,current_version_id,current_resolution_digest,deployed_by_actor_type)
	    SELECT pe.project_id,pe.id,'orders',$2,'resolution','user' FROM project_environments pe WHERE pe.id=$1 RETURNING id`,
		environment, version).Scan(&deployment))
	var revision string
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO braidplane_admin.ftp_artifact_qualifications
	    (project_environment_id,data_source_id,binding_revision,config_digest,credential_reference,directory)
	    SELECT plan.project_environment_id,ds.id,target->>'binding_revision',$2,$3,$4
	    FROM pipeline_deployment_resolutions plan
	    CROSS JOIN LATERAL jsonb_array_elements(convert_from(plan.materialization,'UTF8')::jsonb->'targets') target
	    JOIN data_sources ds ON ds.slug=target->>'data_source'
	    JOIN project_environments pe ON pe.id=plan.project_environment_id AND pe.organization_id=ds.organization_id
	    WHERE plan.project_environment_id=$1 AND plan.pipeline_slug='orders' AND plan.digest='resolution'
	    ON CONFLICT(project_environment_id,data_source_id,binding_revision) DO UPDATE
	        SET config_digest=EXCLUDED.config_digest,credential_reference=EXCLUDED.credential_reference,directory=EXCLUDED.directory
	    RETURNING binding_revision`,
		environment, prototype.PinnedConfigDigest, prototype.CredentialReference, prototype.Directory).Scan(&revision))

	newAttempt := func(ctx context.Context, name slug.Slug) (context.Context, executionbroker.FTPArtifactRequest) {
		t.Helper()
		req := prototype
		req.ArtifactEvidence = ftp.ArtifactEvidence{DeliveryID: uuid.New()}
		req.PublishRequestID = uuid.New()
		var err error
		req.ArtifactEvidence, err = api.PrepareFTPArtifact(ctx, req)
		require.NoError(t, err)
		resolution := "resolution"
		args := jobs.PipelineRunExecutionArgs{
			OrganizationSlug: org, ProjectSlug: "orders", EnvironmentSlug: "test", PipelineSlug: "orders",
			PipelineVersionHash: "synthetic-version", DeploymentResolutionDigest: &resolution, RunSlug: name, Actor: actor,
			Source:    pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI},
			Delegated: true, FTPArtifactProducer: &jobs.FTPArtifactProducer{
				Scope: producerScope, DataSource: req.DataSourceSlug, WriteQuery: "publish", WriteQueryID: queryID, BindingRevision: revision,
			},
		}
		raw, err := json.Marshal(args)
		require.NoError(t, err)
		var job int64
		require.NoError(t, pool.QueryRow(ctx, `INSERT INTO river_job(kind,queue,args,state,max_attempts,attempt,attempted_at)
		    VALUES('pipeline_run_execution',$1,$2,'running',1,1,now()) RETURNING id`, jobs.DelegatedPipelineRunQueue, raw).Scan(&job))
		seedIntent(req, name.String(), deployment)
		exec(`UPDATE pipeline_runs SET worker_job_id=$3,source_type='api',source_root_run_slug=run_slug,
		    source_actor_type=$4,source_actor_slug=$5 WHERE project_environment_id=$1 AND run_slug=$2`,
			environment, name, job, actor.Type.String(), editor)
		exec(`INSERT INTO queued_delegated_authorizations
		    (job_id,cleanup_job_id,grant_id,credential_hash,issuer,audience,principal_id,
		    organization_id,project_id,environment_id,target_id,additional_targets_digest,operation_scope_key,request_digest)
		    SELECT j.id,j.id,$3,$4,$5,$6,$7,pe.organization_id::text,pe.project_id::text,pe.environment_id::text,
		        'pipelines:'||spec.id,'',$8,encode(sha256(convert_to(j.args::text,'UTF8')),'hex')
		    FROM river_job j CROSS JOIN project_environments pe JOIN pipeline_specs spec ON spec.project_id=pe.project_id
		    WHERE pe.id=$1 AND j.id=$2 AND spec.slug='orders'`, environment, job, grant, credentialHash, issuer, audience, principal, runScope)
		input := authorization.QueuedActorInput(authorization.Input{
			Operation: manualOperation, OrgSlug: &org, Action: model.Execute, Resource: model.ResourcePipelines,
			Target: model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: "orders", EnvironmentSlug: "test", Slug: "orders"},
		}, actor)
		req.QueuedSource = &queriessvc.QueuedConnectorSource{JobID: job}
		work := authorization.WithQueuedPublication(ctx, authorization.QueuedPublication{
			JobID: job, Input: input, Request: args, FTPArtifactProducer: true,
			Verify: func(ctx context.Context, tx postgres.DBTX) error {
				return authorization.CheckQueuedFTPArtifactConsent(ctx, tx, job, input, producerScope)
			},
		})
		return work, req
	}

	stores, renames := proxy.stores.Load(), proxy.renames.Load()
	work, req := newAttempt(ctx, "delegated-ftp-producer")
	require.NoError(t, api.PublishFTPArtifact(work, req))
	require.Equal(t, stores+1, proxy.stores.Load())
	require.Equal(t, renames+1, proxy.renames.Load())

	_, forged := newAttempt(ctx, "delegated-ftp-native-fallback")
	forged.QueuedSource = nil
	require.ErrorIs(t, api.PublishFTPArtifact(ctx, forged), executionbroker.ErrFTPArtifactBindingRefused)
	require.Equal(t, stores+1, proxy.stores.Load())

	work, req = newAttempt(ctx, "delegated-ftp-revoked")
	applied := make(chan error, 1)
	revoke := func() {
		_, err := pool.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$2) WHERE grant_id=$1`,
			grant, producerScope)
		applied <- err
	}
	proxy.beforePassive.Store(&revoke)
	t.Cleanup(func() { proxy.beforePassive.Store(nil) })
	require.ErrorContains(t, api.PublishFTPArtifact(work, req), "artifact_publication_uncertain")
	select {
	case err := <-applied:
		require.NoError(t, err)
	default:
		t.Fatal("FTP never requested a passive connection")
	}
	require.Equal(t, stores+1, proxy.stores.Load())
	require.Equal(t, renames+1, proxy.renames.Load())
}
