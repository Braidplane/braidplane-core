package e2e

import (
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
)

func testArtifactCompletionClosure(t *testing.T, pool *pgxpool.Pool, env int64) {
	t.Helper()
	ctx := t.Context()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	var enabled bool
	require.NoError(t, tx.QueryRow(ctx, `SELECT public.pipeline_artifact_handoffs_active()`).Scan(&enabled))
	require.False(t, enabled)

	// SQL writes model a retained trigger that an older API can still update.
	exec(`UPDATE pipeline_versions SET spec_jsonb = '{"steps":[{"kind":"query","slug":"read-artifact","query":{"artifact_input":true}}]}'
        WHERE project_id=(SELECT project_id FROM project_environments WHERE id=$1) AND pipeline_slug='downstream'`, env)
	exec(`UPDATE pipeline_triggers t SET version_policy='pinned', pinned_pipeline_version_id=d.current_version_id,
        revision=t.revision+1, completion_config=completion_config || '{"artifact_handoff":{"upstream_sink_step_slug":"deliver","downstream_query_step_slug":"read-artifact"}}'
        FROM pipeline_deployments d WHERE d.project_environment_id=t.project_environment_id AND d.pipeline_slug=t.pipeline_slug
          AND t.project_environment_id=$1 AND t.slug='after-upstream'`, env)

	insertRun := func(run, root string) {
		t.Helper()
		exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,
            api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,
            source_root_run_slug,deployment_id,deployment_revision,deployment_resolution_digest)
            SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,
                api_version,pipeline_slug,$2,source_environment_slug,'running',0,'fetch','{}','manual',$3,9876,1,'fixture-producer-resolution'
            FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='template'`, env, run, root)
	}
	confirm := func(run, sink string, ageHours int) string {
		t.Helper()
		receipt := uuid.NewString()
		exec(`INSERT INTO pipeline_sink_effects(project_environment_id,run_slug,sink_step_slug,idempotency_key,idempotency_class,
            replay_method,replay_decision,state,succeeded_at)
            VALUES($1,$2,$3,$4,'deduplicated_by_ledger','effect_ledger','fixture','succeeded',clock_timestamp())`, env, run, sink, receipt)
		exec(`INSERT INTO pipeline_artifact_deliveries(id,organization_id,project_id,project_environment_id,producer_attempt_slug,
            sink_step_slug,effect_key,producer_version_id,deployment_id,deployment_resolution_digest,write_query_id,write_query_updated_at,
            data_source_id,source_config_digest,credential_id,credential_updated_at,final_path,staging_path,size_bytes,sha256,
            publish_request_id,submitted_at,submission_token,permit_spent_at,confirmed_at,storage_kind,artifact_format)
            SELECT $4::uuid,pe.organization_id,r.project_id,r.project_environment_id,r.run_slug,$3,$4::text,r.pipeline_version_id,
                r.deployment_id,r.deployment_resolution_digest,1,now(),1,'fixture-source',1,now(),'/fixture/final.csv','/fixture/staging.csv',
                4,repeat('f',64),$5::uuid,now(),$6::uuid,now(),now() - $7::integer * INTERVAL '1 hour','ftp','csv'
            FROM pipeline_runs r JOIN project_environments pe ON pe.id=r.project_environment_id
            WHERE r.project_environment_id=$1 AND r.run_slug=$2`, env, run, sink, receipt, uuid.NewString(), uuid.NewString(), ageHours)
		return receipt
	}
	closeRun := func(run, root, state, reason, receipt string) {
		t.Helper()
		exec(`UPDATE pipeline_runs SET status='succeeded',ended_at=NOW() WHERE project_environment_id=$1 AND run_slug=$2`, env, run)
		var actualState, actualReason, actualReceipt string
		require.NoError(t, tx.QueryRow(ctx, `SELECT state,COALESCE(decision_reason,''),COALESCE(artifact_delivery_id::text,'')
            FROM pipeline_completion_snapshots WHERE project_environment_id=$1 AND final_attempt_run_slug=$2 AND trigger_slug='after-upstream'`,
			env, run).Scan(&actualState, &actualReason, &actualReceipt))
		require.Equal(t, state, actualState)
		require.Equal(t, reason, actualReason)
		require.Equal(t, receipt, actualReceipt)
		var count int
		require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM pipeline_completion_snapshots WHERE project_environment_id=$1
            AND root_run_slug=$2 AND trigger_slug='after-upstream'`, env, root).Scan(&count))
		require.Equal(t, 1, count)
	}
	insertRun("gate-closed", "gate-closed")
	closeRun("gate-closed", "gate-closed", "refused", "artifact_disabled", "")
	exec(`UPDATE pipeline_triggers SET completion_config=completion_config-'artifact_handoff',revision=revision+1
          WHERE project_environment_id=$1 AND slug='after-upstream'`, env)
	insertRun("legacy-edit", "legacy-edit")
	closeRun("legacy-edit", "legacy-edit", "refused", "artifact_disabled", "")

	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true`)
	exec(`UPDATE pipeline_triggers SET revision=revision+1, completion_config=completion_config
            || '{"artifact_handoff":{"upstream_sink_step_slug":"deliver","downstream_query_step_slug":"read-artifact"}}'
          WHERE project_environment_id=$1 AND slug='after-upstream'`, env)
	insertRun("unclosed-previous", "wrong-attempt")
	confirm("unclosed-previous", "deliver", 0)
	insertRun("wrong-attempt", "wrong-attempt")
	confirm("wrong-attempt", "other-sink", 0)
	closeRun("wrong-attempt", "wrong-attempt", "refused", "artifact_not_delivered", "")

	insertRun("exact-attempt", "exact-attempt")
	exact := confirm("exact-attempt", "deliver", 0)
	closeRun("exact-attempt", "exact-attempt", "pending", "", exact)

	insertRun("capacity-expired", "capacity-expired")
	old := confirm("capacity-expired", "deliver", 25)
	closeRun("capacity-expired", "capacity-expired", "pending", "", old)
	exec(`UPDATE pipeline_completion_snapshots SET decision_reason='capacity_waiting'
        WHERE project_environment_id=$1 AND final_attempt_run_slug='capacity-expired'`, env)
	var org, project, environment slug.Slug
	var snapshotID int
	require.NoError(t, tx.QueryRow(ctx, `SELECT o.slug,p.slug,e.slug,s.id
        FROM project_environments pe JOIN organizations o ON o.id=pe.organization_id
        JOIN projects p ON p.id=pe.project_id JOIN environments e ON e.id=pe.environment_id
        JOIN pipeline_completion_snapshots s ON s.project_environment_id=pe.id AND s.final_attempt_run_slug='capacity-expired'
        WHERE pe.id=$1`, env).Scan(&org, &project, &environment, &snapshotID))
	expired, err := pipelinetriggers.NewRepository().LoadCompletionSnapshot(ctx, tx, org, project, environment, snapshotID)
	require.NoError(t, err)
	require.Equal(t, "artifact_expired", expired.DecisionReason)

	t.Run("hard removal releases capacity for pending artifact snapshots", func(t *testing.T) {
		scope, err := tx.Begin(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, scope.Rollback(ctx)) }()
		const capacity = `SELECT count(*) FROM pipeline_completion_capacity
            WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND closure_id=$2`
		var closureID int64
		require.NoError(t, scope.QueryRow(ctx, `SELECT closure_id FROM pipeline_completion_snapshots
            WHERE project_environment_id=$1 AND final_attempt_run_slug='exact-attempt'`, env).Scan(&closureID))
		var count int
		require.NoError(t, scope.QueryRow(ctx, capacity, org, closureID).Scan(&count))
		require.Equal(t, 1, count)
		_, err = scope.Exec(ctx, `DELETE FROM project_environments WHERE id=$1`, env)
		require.NoError(t, err)
		require.NoError(t, scope.QueryRow(ctx, capacity, org, closureID).Scan(&count))
		require.Zero(t, count)
	})

	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false`)
	exec(`UPDATE pipeline_triggers SET completion_config=completion_config-'artifact_handoff',revision=revision+1
          WHERE project_environment_id=$1 AND slug='after-upstream'`, env)
	insertRun("after-downgrade-edit", "after-downgrade-edit")
	confirm("after-downgrade-edit", "deliver", 0)
	closeRun("after-downgrade-edit", "after-downgrade-edit", "refused", "artifact_disabled", "")

	exec(`DELETE FROM braidplane_admin.pipeline_artifact_activation`)
	insertRun("absent-gate", "absent-gate")
	closeRun("absent-gate", "absent-gate", "refused", "artifact_disabled", "")
	_, err = tx.Exec(ctx, `UPDATE pipeline_completion_snapshots SET artifact_delivery_id=NULL
        WHERE project_environment_id=$1 AND final_attempt_run_slug='exact-attempt'`, env)
	require.ErrorContains(t, err, "completion execution identity is immutable")
}
