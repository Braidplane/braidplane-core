package ftpartifact

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
)

func testCompletionReadFence(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, api *executionbroker.Broker,
	org slug.Slug, project, environment int64, req executionbroker.FTPArtifactRequest, foreignReceipt uuid.UUID,
	calls, writes *atomic.Int64, failTransport *atomic.Bool, proxy *ftpRenameProxy, machine bool,
) {
	t.Helper()
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	editor := org.String() + "-editor"
	exec(`INSERT INTO users(slug,email,role,verified_at) VALUES($1,$2,'user',NOW())`, editor, editor+"@example.test")
	exec(`INSERT INTO roles(organization_id,slug,name) SELECT id,'handoff-editor','Editor' FROM organizations WHERE slug=$1`, org)
	exec(`INSERT INTO organization_members(organization_id,user_id,role_id)
        SELECT r.organization_id,u.id,r.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN users u
        WHERE o.slug=$1 AND r.slug='handoff-editor' AND u.slug=$2`, org, editor)
	exec(`INSERT INTO permissions(resource,action) VALUES ('pipelines','read'),('pipelines','execute'),('pipeline_triggers','update'),('queries','execute') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id)
        SELECT r.id,perm.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions perm
        WHERE o.slug=$1 AND r.slug='handoff-editor' AND (perm.resource,perm.action) IN
            (('pipelines','read'),('pipelines','execute'),('pipeline_triggers','update'),('queries','execute'))`, org)
	exec(`INSERT INTO pipeline_specs(project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit)
        VALUES($1,'consumer','Consumer','{}','consumer-version','consumer.yaml','refs/heads/main',repeat('b',40))`, project)
	exec(`INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization)
        VALUES($1,'consumer','fixture','consumer-version',1,'fixture')`, project)
	exec(`INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization)
        VALUES($1,$2,'consumer','fixture','receipt-consumer-plan','fixture')`, project, environment)
	exec(`WITH refs AS (
        INSERT INTO data_source_refs(pipeline_spec_id,slug,name,data_source_type,required_capabilities)
        SELECT id,'files','Files','ftp','{}' FROM pipeline_specs WHERE project_id=$1 AND slug IN ('orders','consumer')
        RETURNING id,pipeline_spec_id
    ) INSERT INTO data_source_bindings (organization_id,project_id,project_environment_id,pipeline_spec_id,data_source_ref_id,data_source_id)
    SELECT pe.organization_id,pe.project_id,pe.id,refs.pipeline_spec_id,refs.id,q.data_source_id
    FROM refs CROSS JOIN project_environments pe CROSS JOIN queries q WHERE pe.id=$2 AND q.id=$3`, project, environment, req.ReadQueryID)
	exec(`INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization)
        VALUES($1,'orders','fixture','synthetic-version',1,'fixture')`, project)
	exec(`INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization)
        SELECT $1,$2,'orders','fixture','resolution',convert_to(jsonb_build_object('targets',jsonb_build_array(jsonb_build_object(
            'role','sink','step','sink','data_source',src.slug,'reference','files','binding_revision',b.updated_at,'config_digest',$3::text)))::text,'UTF8')
        FROM data_source_bindings b JOIN pipeline_specs ps ON ps.id=b.pipeline_spec_id AND ps.slug='orders'
        JOIN data_sources src ON src.id=b.data_source_id WHERE b.project_environment_id=$2`, project, environment, req.PinnedConfigDigest)
	var version, deployment int64
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_hash)
        VALUES($1,'consumer','consumer-version') RETURNING id`, project).Scan(&version))
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,
        current_version_id,current_resolution_digest,deployed_by_actor_type)
        VALUES($1,$2,'consumer',$3,'receipt-consumer-plan','user') RETURNING id`, project, environment, version).Scan(&deployment))
	exec(`INSERT INTO pipeline_triggers(project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,
        version_policy,pinned_pipeline_version_id,created_by_actor_type,updated_by_actor_type,updated_by_actor_slug,completion_config)
        SELECT project_id,$2,id,slug,'handoff','Handoff','completion',true,'pinned',$3,'user','user',$4,
           '{"upstream_pipeline_slug":"orders","condition":"success","execution_grant_enabled":true,
             "artifact_handoff":{"upstream_sink_step_slug":"sink","downstream_query_step_slug":"verify-file"}}'::jsonb
        FROM pipeline_specs WHERE project_id=$1 AND slug='consumer'`, project, environment, version, editor)
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO pipeline_completion_snapshots(organization_id,project_environment_id,closure_id,
        trigger_id,trigger_revision,trigger_slug,root_run_slug,final_attempt_run_slug,downstream_pipeline_slug,selected_version_id,
        selected_version_hash,selected_deployment_revision,selected_resolution_digest,selected_materialization,trigger_configuration,
        closure_authority,causal_depth,state,child_run_slug,selected_deployment_id,ancestor_pipeline_slugs,artifact_delivery_id)
        SELECT c.organization_id,c.project_environment_id,c.id,t.id,t.revision,t.slug,c.root_run_slug,c.final_attempt_run_slug,t.pipeline_slug,
            $2,'consumer-version',d.revision,d.current_resolution_digest,
            convert_to(jsonb_build_object('compiled_plan', jsonb_build_object('operations', jsonb_build_array(jsonb_build_object(
                'role','query','step','verify-file','slug',q.slug,'revision',q.updated_at,'content',jsonb_build_object('data',q.data)))),
                'targets',jsonb_build_array(jsonb_build_object('role','query','step','verify-file','data_source',src.slug,
                    'reference','files','binding_revision',b.updated_at)))::text,'UTF8'),
            to_jsonb(t), pipeline_completion_scoped_authority(c.organization_id,c.project_environment_id,to_jsonb(t),false),
            1,'accepted','fixture-consumer',d.id,ARRAY['orders'],$5
        FROM pipeline_run_logical_closures c
        JOIN pipeline_triggers t ON t.project_environment_id=c.project_environment_id AND t.slug='handoff'
        JOIN pipeline_deployments d ON d.id=$3
        JOIN queries q ON q.id=$4 JOIN data_sources src ON src.id=q.data_source_id
        JOIN data_source_bindings b ON b.project_environment_id=c.project_environment_id AND b.pipeline_spec_id=t.pipeline_id
        WHERE c.project_environment_id=$1 AND c.final_attempt_run_slug='produce' RETURNING id`,
		environment, version, deployment, req.ReadQueryID, req.DeliveryID,
	).Scan(&req.CompletionSnapshotID))
	req.ConsumerAttempt = "fixture-consumer"
	exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,
        run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,
        deployment_id,deployment_revision,deployment_resolution_digest)
        SELECT $1,$2,$3,'consumer-version','v1','consumer','fixture-consumer','test','running',0,'verify-file','{}','completion',
            'fixture-consumer',id,revision,current_resolution_digest FROM pipeline_deployments WHERE id=$4`, project, environment, version, deployment)

	before, beforeWrites := calls.Load(), writes.Load()
	wrongAttempt := req
	wrongAttempt.ConsumerAttempt = "wrong-attempt"
	_, err := api.ReadFTPArtifact(ctx, wrongAttempt)
	require.ErrorContains(t, err, "artifact_binding_refused")
	wrongSnapshot := req
	wrongSnapshot.CompletionSnapshotID += 1000
	_, err = api.ReadFTPArtifact(ctx, wrongSnapshot)
	require.ErrorContains(t, err, "artifact_binding_refused")
	wrongReceipt := req
	wrongReceipt.DeliveryID = uuid.New()
	_, err = api.ReadFTPArtifact(ctx, wrongReceipt)
	require.ErrorContains(t, err, "artifact_binding_refused")
	if !foreignReceipt.IsNil() {
		wrongReceipt.DeliveryID = foreignReceipt
		_, err = api.ReadFTPArtifact(ctx, wrongReceipt)
		require.ErrorContains(t, err, "artifact_binding_refused")
	}
	require.Equal(t, before, calls.Load())

	failTransport.Store(true)
	_, err = api.ReadFTPArtifact(ctx, req)
	var outcome executionbroker.FTPArtifactError
	require.ErrorAs(t, err, &outcome)
	require.True(t, outcome.RetryableRead())
	exec(`UPDATE pipeline_runs SET status='failed',ended_at=clock_timestamp()
        WHERE project_environment_id=$1 AND run_slug='fixture-consumer'`, environment)
	exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,
        run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,source_root_run_slug,source_attempt_number,
        source_retry_of_run_slug,deployment_id,deployment_revision,deployment_resolution_digest)
        SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,
            'fixture-consumer-retry-2',source_environment_slug,'running',0,step_slug,'{}',source_type,source_root_run_slug,2,
            run_slug,deployment_id,deployment_revision,deployment_resolution_digest
        FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='fixture-consumer'`, environment)
	req.ConsumerAttempt = "fixture-consumer-retry-2"
	rows, err := api.ReadFTPArtifact(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"id": "102"}}, rows.Rows)

	for _, pipeline := range []string{"consumer", "orders"} {
		t.Run(pipeline+" binding revision changed before reading", func(t *testing.T) {
			const shiftBinding = `UPDATE data_source_bindings b SET updated_at=b.updated_at+($3::int * INTERVAL '1 second')
                FROM pipeline_specs ps WHERE b.pipeline_spec_id=ps.id AND b.project_environment_id=$1 AND ps.slug=$2`
			exec(shiftBinding, environment, pipeline, 1)
			t.Cleanup(func() { exec(shiftBinding, environment, pipeline, -1) })
			_, err := api.ReadFTPArtifact(ctx, req)
			require.ErrorContains(t, err, "artifact_binding_refused")
			require.Equal(t, before+2, calls.Load())
		})
	}

	t.Run("a valid bound read refuses when activation closes", func(t *testing.T) {
		_, err := pool.Exec(ctx, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled = false`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := pool.Exec(context.WithoutCancel(ctx), `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled = true`)
			require.NoError(t, err)
		})
		_, err = api.ReadFTPArtifact(ctx, req)
		require.ErrorContains(t, err, "artifact_binding_refused")
		require.Equal(t, before+2, calls.Load())
	})

	exec(`DELETE FROM role_permissions rp USING roles r, organizations o, permissions perm
        WHERE rp.role_id=r.id AND r.organization_id=o.id AND o.slug=$1 AND r.slug='handoff-editor'
            AND rp.permission_id=perm.id AND perm.resource='queries' AND perm.action='execute'`, org)
	_, err = api.ReadFTPArtifact(ctx, req)
	require.ErrorContains(t, err, "artifact_binding_refused")
	require.Equal(t, before+2, calls.Load())
	require.Equal(t, beforeWrites, writes.Load())

	// Legacy readers cannot skip the completion authority on a bound receipt.
	legacy := req
	legacy.CompletionSnapshotID, legacy.ConsumerAttempt = 0, ""
	_, err = api.ReadFTPArtifact(ctx, legacy)
	require.ErrorContains(t, err, "artifact_binding_refused")
	require.Equal(t, before+2, calls.Load())

	t.Run("revoked query access stops the FTP transfer before RETR", func(t *testing.T) {
		const grantQuery = `INSERT INTO role_permissions(role_id,permission_id)
		    SELECT r.id,perm.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions perm
		    WHERE o.slug=$1 AND r.slug='handoff-editor' AND perm.resource='queries' AND perm.action='execute'`
		const revokeQuery = `DELETE FROM role_permissions rp USING roles r, organizations o, permissions perm
		    WHERE rp.role_id=r.id AND r.organization_id=o.id AND o.slug=$1 AND r.slug='handoff-editor'
		        AND rp.permission_id=perm.id AND perm.resource='queries' AND perm.action='execute'`
		exec(grantQuery, org)
		beforeRetrievals := proxy.retrievals.Load()
		revoked := make(chan error, 1)
		beforePassive := func() {
			_, err := pool.Exec(ctx, revokeQuery, org)
			revoked <- err
		}
		proxy.beforePassive.Store(&beforePassive)
		t.Cleanup(func() { proxy.beforePassive.Store(nil) })
		_, err := api.ReadFTPArtifact(ctx, req)
		require.ErrorIs(t, err, executionbroker.ErrFTPArtifactBindingRefused)
		select {
		case err := <-revoked:
			require.NoError(t, err)
		default:
			t.Fatal("FTP never requested a passive connection")
		}
		require.Equal(t, beforeRetrievals, proxy.retrievals.Load())
		require.Equal(t, beforeWrites, writes.Load())
	})
	t.Run("standing artifact read retains originating authority", func(t *testing.T) {
		testStandingArtifactRead(t, ctx, pool, api, org, environment, editor, req, proxy, machine)
	})
}
